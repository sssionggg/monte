//! Checks against the live Gum, which has no testnet, and a benchmark. All are
//! ignored by default, and the ones that trade use real money: give them a
//! wallet that holds only what it may lose.

use super::*;
use crate::gum::wire::NewOrder;
use crate::gum::{REST, WEBSOCKET, definition_blocking, signing::Lifetime};
use crate::market_rest::get_json;
use monte_core::{OrderType, Side, TimeInForce};
use monte_execution::{CancelOrderRequest, ExecutionVenue, OrderEvent};
use std::time::Instant as Clock;

const SYMBOL: &str = "SOL";
const INSTRUMENT: &str = "GUM.SOLUSDCP";

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Reads one account, as anyone may, and listens to it for 20 s. Sends
/// nothing. `GUM_TEST_ACCOUNT` is a trading account's address; one that quotes
/// SOL exercises the most. Run with `GUM_TEST_ACCOUNT=... cargo test -p
/// monte-venues gum::live::checks::reads -- --ignored --nocapture`.
#[test]
#[ignore = "reads the live Gum API"]
fn reads_a_live_account() {
    let account: Pubkey = std::env::var("GUM_TEST_ACCOUNT")
        .expect("set GUM_TEST_ACCOUNT")
        .parse()
        .unwrap();
    let units = Units::new(&definition_blocking(REST, INSTRUMENT).unwrap()).unwrap();
    runtime().block_on(async {
        let rest = Rest::new(REST).unwrap();
        let orders = rest.open_orders(&account).await.unwrap();
        for order in orders.iter().filter(|order| order.symbol == SYMBOL) {
            units.parse_quantity(&order.initial_size).unwrap();
            units.parse_quantity(&order.remaining_size).unwrap();
        }
        let positions = rest.positions(&account).await.unwrap();
        let position = rest::position_lots(&positions, SYMBOL, &units).unwrap();
        let history = rest.recent_history(&account, SYMBOL).await.unwrap();
        println!(
            "{} open orders, SOL position {}, {} past SOL orders",
            orders.len(),
            units.position_text(position),
            history.len()
        );
        let fees = FeeBps::new(0.5, 3.5).unwrap();
        println!("fees: {:?}", rest::fee_warning(&history, fees));

        let mut connection = open_session(WEBSOCKET, &account).await.unwrap();
        let mut seen = std::collections::BTreeMap::<String, usize>::new();
        let _ = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let frame = connection.socket.next().await;
                let frame = read_frame(&mut connection.socket, frame, VENUE).await;
                let Some(text) = frame.unwrap() else {
                    continue;
                };
                let kind = match wire::parse(&text).unwrap() {
                    Message::Event(event) => event.action,
                    Message::Position(row) => {
                        if row.symbol == SYMBOL {
                            row.lots(&units).unwrap();
                        }
                        "position".to_owned()
                    }
                    Message::Blockhash(_) => "blockhash".to_owned(),
                    other => panic!("unexpected {other:?}"),
                };
                *seen.entry(kind).or_default() += 1;
            }
        })
        .await;
        println!("{seen:?}");
        assert!(seen["blockhash"] > 0);
    });
}

struct Trial {
    venue: WorkerVenue,
    definition: MarketDefinition,
    bid: f64,
    ask: f64,
}

impl Trial {
    fn start() -> Self {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Quotes {
            best_bid: f64,
            best_ask: f64,
        }
        let key = std::env::var("GUM_TEST_KEY").expect("set GUM_TEST_KEY");
        let definition = definition_blocking(REST, INSTRUMENT).unwrap();
        let config = GumLiveConfig {
            instrument: INSTRUMENT.into(),
            tick_size: definition.tick_size.parse().unwrap(),
            definition: definition.clone(),
            rest_url: REST.into(),
            websocket_url: WEBSOCKET.into(),
            signer: SolanaSigner::from_base58(key.trim()).unwrap(),
            subaccount_id: std::env::var("GUM_TEST_SUBACCOUNT").map_or(0, |id| id.parse().unwrap()),
            fees: FeeBps::new(0.5, 3.5).unwrap(),
            order_ttl: Some(60),
        };
        let venue = connect_gum_live_venue(config).unwrap();
        let quotes: Quotes = runtime()
            .block_on(get_json(
                &reqwest::Client::new(),
                VENUE,
                &format!("{REST}/market/{SYMBOL}"),
            ))
            .unwrap();
        Self {
            venue,
            definition,
            bid: quotes.best_bid,
            ask: quotes.best_ask,
        }
    }

    /// An order of about $6, over Gum's $5 minimum.
    fn order(&self, id: &str, side: Side, price: f64, ioc: bool) -> SubmitOrderRequest {
        let round = |value: f64, step: &str| {
            let step: f64 = step.parse().unwrap();
            let decimals = (-step.log10()).round().max(0.0) as usize;
            let text = format!("{:.decimals$}", (value / step).ceil() * step);
            text.parse::<f64>().unwrap()
        };
        SubmitOrderRequest {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.into(),
            actor_id: "check".into(),
            instrument: INSTRUMENT.into(),
            side,
            order_type: OrderType::Limit,
            time_in_force: if ioc {
                TimeInForce::Ioc
            } else {
                TimeInForce::Gtc
            },
            price: round(price, &self.definition.tick_size),
            quantity: round(6.0 / price, &self.definition.quantity_step),
            post_only: !ioc,
            reference_price: None,
        }
    }

    /// Collect events until one satisfies `last`.
    fn until(&mut self, what: &str, last: impl Fn(&OrderEvent) -> bool) -> Vec<OrderEvent> {
        let started = Clock::now();
        let mut events = Vec::new();
        while started.elapsed() < Duration::from_secs(20) {
            self.venue.check_health().unwrap();
            events.extend(self.venue.poll());
            if events.iter().any(&last) {
                println!("{what} after {:?}: {events:#?}", started.elapsed());
                return events;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        panic!("{what}: timed out after {events:?}");
    }
}

/// Rests a post-only buy 3% under the market, cancels it, and has one that
/// would cross refused. Nothing should fill. Needs a funded account with no
/// SOL orders. Run with `GUM_TEST_KEY=<base58 key> cargo test -p monte-venues
/// gum::live::checks::rests -- --ignored --nocapture`.
#[test]
#[ignore = "trades on the live Gum"]
fn rests_cancels_and_refuses_to_cross() {
    let mut trial = Trial::start();
    let resting = trial.order("rest", Side::Buy, trial.bid * 0.97, false);
    trial.venue.submit(resting.clone()).unwrap();
    trial.until("accepted", |event| {
        matches!(event, OrderEvent::Accepted { .. })
    });
    let cancel = CancelOrderRequest {
        timestamp: now_timestamp_ns(),
        internal_order_id: resting.internal_order_id,
        venue_order_id: None,
        actor_id: resting.actor_id,
        instrument: resting.instrument,
        side: resting.side,
    };
    trial.venue.cancel(cancel).unwrap();
    trial.until("canceled", |event| {
        matches!(event, OrderEvent::CancelAccepted { .. })
    });

    let crossing = trial.order("cross", Side::Buy, trial.ask * 1.002, false);
    trial.venue.submit(crossing).unwrap();
    trial.until("refused", |event| {
        matches!(
            event,
            OrderEvent::Rejected {
                reason: RejectReason::PostOnlyWouldCross(_),
                ..
            }
        )
    });
}

/// Buys about $6 of SOL with an immediate-or-cancel order and sells it back,
/// which costs the spread and two taker fees, then lets an order that cannot
/// match expire. Run as the check above, with `gum::live::checks::fills`.
#[test]
#[ignore = "trades on the live Gum, and fills"]
fn fills_and_expires_immediate_or_cancel_orders() {
    let mut trial = Trial::start();
    let ended = |event: &OrderEvent| {
        matches!(
            event,
            OrderEvent::Expired { .. }
                | OrderEvent::Filled {
                    left_book: true,
                    ..
                }
        )
    };
    for (id, side, price) in [
        ("buy", Side::Buy, trial.ask * 1.005),
        ("sell", Side::Sell, trial.bid * 0.995),
    ] {
        let order = trial.order(id, side, price, true);
        let quantity = order.quantity;
        trial.venue.submit(order).unwrap();
        let filled: f64 = trial
            .until(id, ended)
            .iter()
            .map(|event| match event {
                OrderEvent::Filled { quantity, .. } => *quantity,
                _ => 0.0,
            })
            .sum();
        assert!(
            (filled - quantity).abs() < 1e-9,
            "{id} filled {filled} of {quantity}; check the position by hand"
        );
    }
    let hopeless = trial.order("hopeless", Side::Buy, trial.bid * 0.97, true);
    trial.venue.submit(hopeless).unwrap();
    trial.until("expired", |event| {
        matches!(event, OrderEvent::Expired { .. })
    });
}

/// What encoding and signing cost. Run with `cargo test --release -p
/// monte-venues gum::live::checks::bench -- --ignored --nocapture`.
#[test]
#[ignore = "local CPU benchmark"]
fn bench_encoding_and_signing() {
    let sender = Sender::new(
        SolanaSigner::from_seed([7; 32]),
        Pubkey([5; 32]),
        0,
        SYMBOL.into(),
    );
    let blockhash = Pubkey([9; 32]);
    let count = 20_000u64;
    let measure = |what: &str, run: &dyn Fn(u64) -> String| {
        let started = Clock::now();
        for n in 0..count {
            std::hint::black_box(run(1_700_000_000_000_000_000 + n));
        }
        let each = started.elapsed().as_secs_f64() * 1e6 / count as f64;
        println!("{what}: {each:.2} us/op");
    };
    measure("place", &|client_order_id| {
        let order = NewOrder {
            client_order_id,
            side: Side::Buy,
            post_only: true,
            lifetime: Lifetime::Seconds(60),
            price_lots: 100_250,
            base_lots: 150,
            price_text: "100.25".into(),
            quantity_text: "1.5".into(),
        };
        sender.place(&order, &blockhash)
    });
    measure("cancel", &|id| sender.cancel(id, &blockhash));
}

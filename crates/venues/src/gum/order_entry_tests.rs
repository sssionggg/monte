//! Gum order entry against a fake Gum: one HTTP and one WebSocket server
//! that hold an account, and that a test drives like the chain would.

use super::MarketDefinition;
use super::live::{GumLiveConfig, Limits, spawn_live_venue_with};
use super::orders::recovery::{Evidence, Recovery};
use super::orders::{GumOrders, Patience, Reaction, Setup};
use super::rest::{HistoryOrder, OpenOrder};
use super::units::Units;
use super::wire::{AccountEvent, Request};
use crate::WorkerVenue;
use crate::live_session::RecoveryLimits;
use crate::recovery::{Reply, Step};
use crate::recovery_conformance::Account;
use crate::solana::{Pubkey, SolanaSigner};
use crate::worker::{VenueEvent, assert_timings, assert_timings_unordered, wait_for_events};
use futures_util::{SinkExt, StreamExt};
use monte_core::{OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FeeBps, FillLiquidity, OrderEvent,
    RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

const ACCOUNT: Pubkey = Pubkey([5; 32]);

/// SOL as Gum lists it.
pub(super) fn sol() -> MarketDefinition {
    MarketDefinition {
        schema_version: super::DEFINITION_SCHEMA_VERSION,
        instrument: "GUM.SOLUSDCP".into(),
        symbol: "SOL".into(),
        market_address: "So1Market111111111111111111111111111111111".into(),
        base: "SOL".into(),
        quote: "USDC".into(),
        tick_size: "0.001".into(),
        quantity_step: "0.01".into(),
        min_quantity: "0.01".into(),
        min_notional: "5".into(),
        base_decimals: 6,
        base_lot_size: 10_000,
        quote_lot_size: 10,
    }
}

fn buy(id: &str) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: id.into(),
        actor_id: "quoter".into(),
        instrument: "GUM.SOLUSDCP".into(),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 100.0,
        quantity: 1.5,
        post_only: true,
        reference_price: None,
    }
}

/// Both ways a strategy can ask for immediate-or-cancel.
fn iocs(id: &str) -> [SubmitOrderRequest; 2] {
    let limit = SubmitOrderRequest {
        time_in_force: TimeInForce::Ioc,
        post_only: false,
        ..buy(id)
    };
    let ioc = SubmitOrderRequest {
        order_type: OrderType::Ioc,
        ..limit.clone()
    };
    [limit, ioc]
}

fn cancel(id: &str) -> CancelOrderRequest {
    let order = buy(id);
    CancelOrderRequest {
        timestamp: 1,
        internal_order_id: order.internal_order_id,
        venue_order_id: None,
        actor_id: order.actor_id,
        instrument: order.instrument,
        side: order.side,
    }
}

fn seconds() -> u64 {
    crate::worker::now_timestamp_ns() / 1_000_000_000
}

// ---------------------------------------------------------------------------
// The fake server.

enum Control {
    Send(String),
    Drop,
}

#[derive(Default)]
struct State {
    /// Set by the shared recovery scenarios, which lose every reply.
    scenario: Option<Account>,
    /// Posted actions, oldest first.
    posts: Vec<Value>,
    /// Refusals for the next posts, oldest first.
    refusals: Vec<String>,
    /// Whether an accepted post produces the chain's event for it.
    silent: bool,
    accounts: Vec<Value>,
    resting: Vec<Value>,
    history: Vec<Value>,
    positions: Vec<Value>,
    cancel_alls: usize,
    last_cancel_all: Option<std::time::Instant>,
    /// Orders that ignore a cancel-all.
    stubborn: bool,
    /// Orders that fill 0.5 just before a cancel-all reaches them.
    racing: bool,
    /// An order that lands as the first connection subscribes.
    landing: Option<Value>,
    triggers: Vec<Value>,
    /// Responses dropped before they are sent, by path ending.
    lost: HashMap<&'static str, usize>,
    history_queries: Vec<String>,
    refuse_subscription: Option<&'static str>,
    /// Stop sending new blockhashes.
    stalled: bool,
    connections: usize,
    socket: Option<mpsc::UnboundedSender<Control>>,
}

struct FakeGum {
    rest_url: String,
    websocket_url: String,
    state: Arc<Mutex<State>>,
    /// Stops the server when the test drops it.
    _stop: tokio::sync::oneshot::Sender<()>,
}

fn cross_account() -> Value {
    json!({"pubkey": ACCOUNT, "subaccountId": 0, "isolated": false, "market": null,
           "data": {"tokenBalance": 1_000_000_000}})
}

fn resting_row(client_order_id: u64, size: &str, left: &str) -> Value {
    json!({"symbol": "SOL", "orderId": format!("9{client_order_id}"), "side": "Bid",
           "clientOrderId": client_order_id.to_string(), "price": "100",
           "initialSize": size, "remainingSize": left, "isolated": false})
}

fn history_row(client_order_id: u64, filled: &str, status: &str, transactions: Value) -> Value {
    json!({"clientOrderId": client_order_id.to_string(), "originalSize": "1.5",
           "filledSize": filled, "status": status, "transactions": transactions})
}

fn event(action: &str, client_order_id: u64, fields: Value) -> Value {
    let mut event = json!({
        "action": action, "signature": format!("{action}-{client_order_id}"), "market": "SOL",
        "clientOrderId": client_order_id.to_string(), "timestamp": seconds(),
    });
    for (key, value) in fields.as_object().expect("fields") {
        event[key] = value.clone();
    }
    event
}

fn canceled(client_order_id: u64, left: u64, reason: &str) -> Value {
    event(
        "Cancel",
        client_order_id,
        json!({"baseLots": left, "reason": reason}),
    )
}

/// A fill at 100, as the maker unless `taker` is our account.
fn fill(client_order_id: u64, signature: &str, lots: u64, taker: Pubkey) -> Value {
    let fields = json!({
        "signature": signature, "baseLots": lots, "pricePerLot": 100_000, "taker": taker,
        "makerOrderId": "77", "takerSeqNum": 3,
    });
    event("Fill", client_order_id, fields)
}

impl State {
    fn push(&self, kind: &str, data: Value) {
        let now = crate::worker::now_timestamp_ns() / 1_000_000;
        let message = json!({"type": kind, "data": data, "ts": now});
        if let Some(socket) = &self.socket {
            let _ = socket.send(Control::Send(message.to_string()));
        }
    }

    fn drop_socket(&self) {
        if let Some(socket) = &self.socket {
            let _ = socket.send(Control::Drop);
        }
    }

    fn lose(&mut self, path: &str) -> bool {
        let found = self
            .lost
            .iter_mut()
            .find(|(ending, left)| path.ends_with(**ending) && **left > 0);
        found.map(|(_, left)| *left -= 1).is_some()
    }

    fn post(&mut self, message: &Value) {
        let action = message["payload"]["action"].clone();
        let id: u64 = action["clientOrderId"].as_str().unwrap().parse().unwrap();
        let placing = action["method"] == "place";
        self.posts.push(action);
        if let Some(account) = &mut self.scenario {
            if placing {
                if let Some((filled, _)) = account.place(id.to_string(), id.to_string()) {
                    let filled = filled.parse().unwrap();
                    self.history.push(history_row(
                        filled,
                        "1.5",
                        "filled",
                        json!([{"signature": "missed", "type": "fill", "timestamp": seconds(),
                                "price": "100", "size": "1.5", "fee": "0.0075", "role": "maker"}]),
                    ));
                    self.positions = vec![json!({"symbol": "SOL", "side": "Bid", "size": "1.5"})];
                }
                self.drop_socket();
            } else {
                let dropped = account.cancel(&id.to_string(), true);
                if !account.open {
                    self.history
                        .push(history_row(id, "0", "cancelled", json!([])));
                }
                if dropped {
                    self.drop_socket();
                }
            }
            return;
        }
        if !self.refusals.is_empty() {
            let error = self.refusals.remove(0);
            let reply = json!({"id": message["id"], "success": false, "error": error});
            return self.push("request", reply);
        }
        self.push("request", json!({"id": message["id"], "success": true}));
        if self.silent {
            return;
        }
        if placing {
            self.resting.push(resting_row(id, "1.5", "1.5"));
            self.push(
                "tradingAccountEvents",
                event("Submit", id, json!({"baseLots": 150})),
            );
        } else {
            let name = id.to_string();
            self.resting.retain(|row| row["clientOrderId"] != name);
            self.push("tradingAccountEvents", canceled(id, 150, "UserRequest"));
        }
    }

    /// The response to an HTTP request, or `None` to drop it.
    fn http(&mut self, method: &str, target: &str) -> Option<(u16, Value)> {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        if self.lose(path) {
            return None;
        }
        Some(match (method, path.rsplit('/').next().unwrap()) {
            ("GET", "blockhash") => (200, json!({"blockhash": Pubkey([9; 32])})),
            ("GET", "tradingAccount") => (200, json!({"exists": true, "accounts": self.accounts})),
            ("GET", "orders") => {
                if let Some(account) = &mut self.scenario {
                    if account.fail_read() {
                        return None;
                    }
                    let row = account.snapshot().map(|(id, _)| id.parse().unwrap());
                    let rows: Vec<_> = row
                        .map(|id| resting_row(id, "1.5", "1.5"))
                        .into_iter()
                        .collect();
                    return Some((200, json!(rows)));
                }
                (200, json!(self.resting))
            }
            ("GET", "orderHistory") => {
                self.history_queries.push(query.to_owned());
                let hidden = self.scenario.as_mut().is_some_and(Account::hide_history);
                let rows = if hidden { &[][..] } else { &self.history[..] };
                (200, json!({"orders": rows}))
            }
            ("GET", "positions") => (200, json!(self.positions)),
            ("GET", "conditionalOrders") => (200, json!(self.triggers)),
            ("POST", "cancel-all") => {
                self.cancel_alls += 1;
                self.last_cancel_all = Some(std::time::Instant::now());
                if let Some(account) = &mut self.scenario {
                    account.open = false;
                }
                if !self.stubborn {
                    for row in std::mem::take(&mut self.resting) {
                        let id: u64 = row["clientOrderId"].as_str().unwrap().parse().unwrap();
                        self.history
                            .push(history_row(id, "0", "cancelled", json!([])));
                        let filled = if self.racing { 50 } else { 0 };
                        if self.racing {
                            let fill = fill(id, "race", filled, Pubkey([1; 32]));
                            self.push("tradingAccountEvents", fill);
                        }
                        let canceled = canceled(id, 150 - filled, "CancelAll");
                        self.push("tradingAccountEvents", canceled);
                    }
                }
                (200, json!({"success": true}))
            }
            _ => (404, json!({"success": false, "error": "not found"})),
        })
    }
}

async fn serve_http(mut stream: TcpStream, state: Arc<Mutex<State>>) {
    let mut request = Vec::new();
    let mut buffer = [0; 8192];
    // Read the whole request, whose body can come in a write of its own.
    let head = loop {
        match stream.read(&mut buffer).await {
            Ok(read) if read > 0 => request.extend_from_slice(&buffer[..read]),
            _ => return,
        }
        let text = String::from_utf8_lossy(&request);
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let length = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, value)| value.trim().parse().unwrap());
        if body.len() >= length {
            break head.to_owned();
        }
    };
    let mut line = head.split_whitespace();
    let (method, target) = (line.next().unwrap(), line.next().unwrap());
    let Some((status, body)) = state.lock().unwrap().http(method, target) else {
        return;
    };
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 {status} Test\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn serve_socket(stream: TcpStream, state: Arc<Mutex<State>>) {
    let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (sender, mut control) = mpsc::unbounded_channel();
    {
        let mut state = state.lock().unwrap();
        state.socket = Some(sender);
        state.connections += 1;
    }
    let mut blockhashes = tokio::time::interval(Duration::from_millis(20));
    let mut slot = 0u64;
    loop {
        tokio::select! {
            message = control.recv() => {
                let Some(Control::Send(text)) = message else {
                    return;
                };
                if socket.send(Message::Text(text.into())).await.is_err() {
                    return;
                }
            }
            _ = blockhashes.tick() => {
                if !state.lock().unwrap().stalled {
                    slot += 1;
                }
                let mut hash = [9; 32];
                hash[..8].copy_from_slice(&slot.to_le_bytes());
                let text = json!({"type": "blockhash", "data": {"blockhash": Pubkey(hash)}});
                if socket.send(Message::Text(text.to_string().into())).await.is_err() {
                    return;
                }
            }
            frame = socket.next() => {
                let text = match frame {
                    Some(Ok(Message::Text(text))) => text,
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    _ => return,
                };
                let message: Value = serde_json::from_str(&text).unwrap();
                let mut state = state.lock().unwrap();
                if message["method"] == "subscribe" {
                    let landed = state.landing.take();
                    state.resting.extend(landed);
                    let kind = &message["subscription"]["type"];
                    let refused = state.refuse_subscription.is_some_and(|other| kind == other);
                    let reply = json!({"method": "subscribe", "subscription": {"type": kind},
                                       "success": !refused, "error": refused.then_some("no")});
                    state.push("subscription", reply);
                } else {
                    state.post(&message);
                }
            }
        }
    }
}

/// Short waits, so that a test of one takes milliseconds. The rest are long
/// enough never to matter.
fn limits() -> Limits {
    Limits {
        recovery: RecoveryLimits {
            reconnect: Duration::from_secs(5),
            settle: Duration::from_secs(5),
            poll: Duration::from_millis(20),
        },
        patience: patience(),
        silence: Duration::from_secs(30),
        protect: Duration::from_secs(60),
        cooldown: Duration::from_millis(200),
        sweep: Duration::from_millis(200),
        report: Duration::from_millis(200),
    }
}

fn patience() -> Patience {
    Patience {
        answer: Duration::from_secs(30),
        landing: Duration::from_secs(60),
        position: Duration::from_secs(30),
    }
}

impl FakeGum {
    fn start(state: State) -> Self {
        let state = Arc::new(Mutex::new(State {
            accounts: if state.accounts.is_empty() {
                vec![cross_account()]
            } else {
                state.accounts
            },
            ..state
        }));
        let shared = Arc::clone(&state);
        let (ready, addresses) = std::sync::mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let sockets = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let bound = (http.local_addr().unwrap(), sockets.local_addr().unwrap());
                ready.send(bound).unwrap();
                let serve = async {
                    loop {
                        tokio::select! {
                            Ok((stream, _)) = http.accept() => {
                                tokio::spawn(serve_http(stream, Arc::clone(&shared)));
                            }
                            Ok((stream, _)) = sockets.accept() => {
                                tokio::spawn(serve_socket(stream, Arc::clone(&shared)));
                            }
                        }
                    }
                };
                tokio::select! {
                    () = serve => {}
                    _ = stopped => {}
                }
            });
        });
        let (http, sockets) = addresses.recv().unwrap();
        Self {
            rest_url: format!("http://{http}"),
            websocket_url: format!("ws://{sockets}/ws"),
            state,
            _stop: stop,
        }
    }

    fn config(&self) -> GumLiveConfig {
        GumLiveConfig {
            instrument: "GUM.SOLUSDCP".into(),
            definition: sol(),
            tick_size: 0.001,
            rest_url: self.rest_url.clone(),
            websocket_url: self.websocket_url.clone(),
            signer: SolanaSigner::from_seed([7; 32]),
            subaccount_id: 0,
            fees: FeeBps::new(0.5, 3.5).unwrap(),
            order_ttl: None,
        }
    }

    fn connect(state: State, limits: Limits) -> (Self, WorkerVenue) {
        let fake = Self::start(state);
        let venue = spawn_live_venue_with(fake.config(), limits).unwrap();
        (fake, venue)
    }

    /// Why a venue refuses to start on `state`.
    fn refusal(state: State) -> String {
        let fake = Self::start(state);
        match spawn_live_venue_with(fake.config(), limits()) {
            Ok(_) => panic!("started"),
            Err(error) => error.to_string(),
        }
    }

    fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.state.lock().unwrap())
    }

    fn event(&self, event: Value) {
        self.with(|state| state.push("tradingAccountEvents", event));
    }

    /// Wait until `done`, which reads the fake's state.
    #[track_caller]
    fn wait(&self, mut done: impl FnMut(&State) -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !self.with(|state| done(state)) {
            assert!(std::time::Instant::now() < deadline, "timed out");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// The client order ID of the `n`th posted action, once it is there.
    #[track_caller]
    fn posted(&self, n: usize) -> u64 {
        self.wait(|state| state.posts.len() > n);
        self.with(|state| {
            let id = state.posts[n]["clientOrderId"].as_str().unwrap();
            id.parse().unwrap()
        })
    }
}

#[track_caller]
fn next(venue: &mut WorkerVenue) -> OrderEvent {
    let mut events = wait_for_events(venue, |events| !events.is_empty());
    assert_eq!(events.len(), 1, "{events:?}");
    events.pop().unwrap()
}

#[track_caller]
fn fatal_error(venue: &mut WorkerVenue) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(error) = venue.check_health() {
            return error.to_string();
        }
        assert!(std::time::Instant::now() < deadline, "no fatal error");
        std::thread::sleep(Duration::from_millis(2));
    }
}

impl crate::recovery_conformance::Fixture for FakeGum {
    const REARM: bool = false;

    fn connect() -> (Self, WorkerVenue) {
        let state = State {
            scenario: Some(Account::default()),
            ..State::default()
        };
        FakeGum::connect(state, limits())
    }

    fn disconnect(&self) {
        self.with(|state| state.drop_socket());
    }

    fn order_update(&self, _venue_id: &str, client_id: &str, ended: bool) {
        let id = client_id.parse().unwrap();
        self.event(if ended {
            canceled(id, 150, "Expired")
        } else {
            event("Submit", id, json!({}))
        });
    }

    fn buy(id: &str) -> SubmitOrderRequest {
        buy(id)
    }

    fn account<R>(&self, f: impl FnOnce(&mut Account) -> R) -> R {
        self.with(|state| f(state.scenario.as_mut().unwrap()))
    }
}

crate::recovery_conformance::recovery_suite!(FakeGum, preserve_resting);

// ---------------------------------------------------------------------------
// The session against the fake server.

#[test]
fn startup_cancels_what_the_account_rests_in_the_market() {
    let state = State {
        resting: vec![resting_row(1, "1", "1"), resting_row(2, "2", "1")],
        ..State::default()
    };
    let (fake, venue) = FakeGum::connect(state, limits());
    assert_eq!(fake.with(|state| state.cancel_alls), 1);
    drop(venue);
    // Nothing was open, so shutdown had nothing to sweep.
    assert_eq!(fake.with(|state| state.cancel_alls), 1);
}

/// A process that died just after sending an order can leave it to land while
/// the next one starts.
#[test]
fn startup_cancels_an_order_that_lands_after_its_first_look() {
    let state = State {
        landing: Some(resting_row(1, "1", "1")),
        ..State::default()
    };
    let (fake, _venue) = FakeGum::connect(state, limits());
    fake.with(|state| assert!(state.resting.is_empty() && state.cancel_alls == 1));
}

#[test]
fn startup_refuses_an_account_it_cannot_manage() {
    let mut other = resting_row(1, "1", "1");
    other["symbol"] = json!("BTC");
    let mut isolated = resting_row(1, "1", "1");
    isolated["isolated"] = json!(true);
    for (state, expected) in [
        (
            State {
                accounts: vec![json!({"pubkey": ACCOUNT, "subaccountId": 3, "isolated": false})],
                ..State::default()
            },
            "no Gum trading account for subaccount 0",
        ),
        (
            State {
                resting: vec![other],
                stubborn: true,
                ..State::default()
            },
            "BTC order 91",
        ),
        (
            State {
                resting: vec![isolated],
                stubborn: true,
                ..State::default()
            },
            "SOL order 91 (isolated)",
        ),
        (
            State {
                resting: vec![resting_row(1, "1", "1")],
                stubborn: true,
                ..State::default()
            },
            "still resting",
        ),
        (
            State {
                positions: vec![
                    json!({"symbol": "SOL", "side": "Bid", "size": "1", "isolated": true}),
                ],
                ..State::default()
            },
            "isolated-margin SOL position",
        ),
        (
            State {
                triggers: vec![json!({"internalId": 3, "symbol": "SOL", "kind": "StopLoss"})],
                ..State::default()
            },
            "stop-loss armed in SOL",
        ),
        (
            State {
                refuse_subscription: Some("tradingAccountEvents"),
                ..State::default()
            },
            "refused the tradingAccountEvents subscription",
        ),
    ] {
        let error = FakeGum::refusal(state);
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn startup_refuses_a_config_for_another_market_or_grid() {
    let fake = FakeGum::start(State::default());
    let wrong_instrument = GumLiveConfig {
        instrument: "GUM.BTCUSDCP".into(),
        ..fake.config()
    };
    let wrong_tick = GumLiveConfig {
        tick_size: 0.0005,
        ..fake.config()
    };
    for (config, expected) in [
        (wrong_instrument, "not GUM.BTCUSDCP"),
        (wrong_tick, "tick_size"),
    ] {
        let error = spawn_live_venue_with(config, limits()).err().unwrap();
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[test]
fn an_order_lives_from_acceptance_to_cancel() {
    let (fake, mut venue) = FakeGum::connect(State::default(), limits());
    venue.submit(buy("a")).unwrap();
    let id = fake.posted(0);
    let OrderEvent::Accepted { venue_order_id, .. } = next(&mut venue) else {
        panic!("not accepted");
    };
    assert_eq!(venue_order_id.as_str(), id.to_string());
    fake.event(fill(id, "s1", 50, Pubkey([1; 32])));
    let OrderEvent::Filled {
        price,
        quantity,
        liquidity,
        fee_quote,
        transaction_hash,
        left_book,
        ..
    } = next(&mut venue)
    else {
        panic!("not filled");
    };
    assert_eq!((price, quantity, left_book), (100.0, 0.5, false));
    assert_eq!(liquidity, FillLiquidity::Passive);
    assert!((fee_quote - 0.0025).abs() < 1e-12, "{fee_quote}");
    assert_eq!(transaction_hash.as_deref(), Some("s1"));

    fake.with(|state| state.silent = true);
    venue.cancel(cancel("a")).unwrap();
    assert_eq!(fake.posted(1), id);
    fake.event(canceled(id, 100, "UserRequest"));
    assert!(matches!(
        next(&mut venue),
        OrderEvent::CancelAccepted { .. }
    ));
    assert_timings(&mut venue, [("a", true), ("a", true)]);
    fake.with(|state| {
        let methods: Vec<_> = state.posts.iter().map(|post| &post["method"]).collect();
        assert_eq!(methods, ["place", "cancel"]);
    });
}

/// The checklist's rule: every request is timed once, sent or not.
#[test]
fn requests_that_are_never_sent_are_timed_as_unsent() {
    let (fake, mut venue) = FakeGum::connect(State::default(), limits());
    let off_grid = SubmitOrderRequest {
        price: 100.0005,
        ..buy("off-grid")
    };
    venue.submit(off_grid).unwrap();
    assert!(matches!(
        next(&mut venue),
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    venue.cancel(cancel("unknown")).unwrap();
    assert!(matches!(
        next(&mut venue),
        OrderEvent::CancelRejected {
            reason: RejectReason::OrderNotLive(_),
            ..
        }
    ));
    let replace = ReplaceOrderRequest {
        cancel: cancel("old"),
        submit: buy("new"),
    };
    venue.replace(replace).unwrap();
    let events = wait_for_events(&mut venue, |events| events.len() == 2);
    assert!(
        events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { reason, .. } if reason.to_string().contains("no order modify")
        )),
        "{events:?}"
    );
    assert_timings_unordered(
        &mut venue,
        [("off-grid", false), ("unknown", false), ("new", false)],
    );
    assert!(fake.with(|state| state.posts.is_empty()));
}

#[test]
fn cancel_all_sends_one_cancel_for_each_open_order() {
    let (fake, mut venue) = FakeGum::connect(State::default(), limits());
    for id in ["a", "b"] {
        venue.submit(buy(id)).unwrap();
    }
    wait_for_events(&mut venue, |events| events.len() == 2);
    venue
        .cancel_all(vec![cancel("a"), cancel("gone"), cancel("b")])
        .unwrap();
    let events = wait_for_events(&mut venue, |events| events.len() == 3);
    let accepted = events
        .iter()
        .filter(|event| matches!(event, OrderEvent::CancelAccepted { .. }));
    assert_eq!(accepted.count(), 2, "{events:?}");
    assert_eq!(fake.with(|state| state.posts.len()), 4);
    assert_timings_unordered(
        &mut venue,
        [
            ("a", true),
            ("b", true),
            ("a", true),
            ("b", true),
            ("gone", false),
        ],
    );
}

#[test]
fn a_rate_limit_holds_orders_and_resends_cancels() {
    let (fake, mut venue) = FakeGum::connect(State::default(), limits());
    venue.submit(buy("resting")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));

    fake.with(|state| state.refusals = vec!["Rate limit exceeded".into()]);
    venue.submit(buy("refused")).unwrap();
    let limited = |event| {
        matches!(
            event,
            OrderEvent::Rejected {
                reason: RejectReason::RateLimited(_),
                ..
            }
        )
    };
    assert!(limited(next(&mut venue)));
    // Held here, without another request that Gum would count.
    venue.submit(buy("held")).unwrap();
    assert!(limited(next(&mut venue)));
    // A cancel has to go through, so it waits instead.
    fake.with(|state| state.refusals = vec!["Too many in-flight requests".into()]);
    venue.cancel(cancel("resting")).unwrap();
    assert!(matches!(
        next(&mut venue),
        OrderEvent::CancelAccepted { .. }
    ));
    fake.with(|state| {
        let methods: Vec<_> = state.posts.iter().map(|post| &post["method"]).collect();
        assert_eq!(methods, ["place", "place", "cancel", "cancel"]);
    });
    assert_timings(
        &mut venue,
        [
            ("resting", true),
            ("refused", true),
            ("held", false),
            ("resting", true),
        ],
    );
    venue.submit(buy("after")).unwrap();
    // The second refusal holds orders for another cooldown.
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    if limited(events[0].clone()) {
        std::thread::sleep(limits().cooldown);
        venue.submit(buy("later")).unwrap();
        assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    }
}

#[test]
fn a_cancel_waits_for_the_chain_to_accept_the_order() {
    let state = State {
        silent: true,
        ..State::default()
    };
    let (fake, mut venue) = FakeGum::connect(state, limits());
    venue.submit(buy("a")).unwrap();
    let id = fake.posted(0);
    venue.cancel(cancel("a")).unwrap();
    // An order sent after it proves the cancel was read and is waiting.
    venue.submit(buy("b")).unwrap();
    fake.posted(1);
    assert_eq!(fake.with(|state| state.posts[1]["method"].clone()), "place");
    fake.event(event("Submit", id, json!({})));
    assert_eq!(fake.posted(2), id);
    assert_eq!(
        fake.with(|state| state.posts[2]["method"].clone()),
        "cancel"
    );
    fake.event(canceled(id, 150, "UserRequest"));
    let events = wait_for_events(&mut venue, |events| events.len() == 2);
    assert!(
        matches!(events[1], OrderEvent::CancelAccepted { .. }),
        "{events:?}"
    );
    assert_timings(&mut venue, [("a", true), ("b", true), ("a", true)]);
    // Answer the other one too, or shutdown waits until it cannot land.
    fake.event(canceled(fake.posted(1), 150, "Eviction"));
    wait_for_events(&mut venue, |events| events.len() == 2);
}

#[test]
fn a_fill_of_an_order_we_did_not_place_stops_the_strategy() {
    let (fake, mut venue) = FakeGum::connect(State::default(), limits());
    venue.submit(buy("a")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    let mut foreign = fill(42, "s", 10, Pubkey([1; 32]));
    foreign["timestamp"] = json!(seconds() + 5);
    fake.event(foreign);
    let error = fatal_error(&mut venue);
    assert!(error.contains("did not place"), "{error}");
    drop(venue);
    fake.with(|state| assert!(state.cancel_alls >= 1 && state.resting.is_empty()));
}

#[test]
fn shutdown_cancels_open_orders_and_says_so_when_it_cannot() {
    let (fake, mut venue) = FakeGum::connect(State::default(), limits());
    venue.submit(buy("a")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    // A lost response is retried.
    fake.with(|state| state.lost = HashMap::from([("cancel-all", 1), ("orders", 1)]));
    venue.verify_shutdown().unwrap();
    fake.with(|state| assert!(state.resting.is_empty() && state.cancel_alls >= 1));

    let state = State {
        stubborn: true,
        ..State::default()
    };
    let (_fake, mut venue) = FakeGum::connect(state, limits());
    venue.submit(buy("a")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    let error = venue.verify_shutdown().unwrap_err().to_string();
    assert!(error.contains("1 orders still rest"), "{error}");
}

#[test]
fn a_fill_that_races_the_closing_sweep_is_reported() {
    let state = State {
        racing: true,
        ..State::default()
    };
    let (_fake, mut venue) = FakeGum::connect(state, limits());
    venue.submit(buy("a")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    venue.verify_shutdown().unwrap();
    assert_eq!(names(&venue.poll()), ["fill", "expired"]);
}

/// The sweep shares the quota that a refused request used up.
#[test]
fn the_closing_sweep_waits_out_a_rate_limit() {
    let (fake, mut venue) = FakeGum::connect(State::default(), limits());
    venue.submit(buy("a")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    fake.with(|state| state.refusals = vec!["Rate limit exceeded".into()]);
    let refused = std::time::Instant::now();
    venue.submit(buy("b")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Rejected { .. }));
    venue.verify_shutdown().unwrap();
    let swept = fake.with(|state| state.last_cancel_all.unwrap());
    assert!(swept - refused >= limits().cooldown);
}

/// A placement still unanswered at shutdown can land after a sweep.
#[test]
fn shutdown_waits_for_placements_in_flight() {
    let state = State {
        silent: true,
        ..State::default()
    };
    let (fake, mut venue) = FakeGum::connect(state, limits());
    venue.submit(buy("a")).unwrap();
    let id = fake.posted(0);
    let stopped = std::thread::spawn(move || drop(venue));
    std::thread::sleep(Duration::from_millis(100));
    assert!(!stopped.is_finished());
    assert_eq!(fake.with(|state| state.cancel_alls), 0);
    fake.with(|state| state.resting.push(resting_row(id, "1.5", "1.5")));
    fake.event(event("Submit", id, json!({})));
    stopped.join().unwrap();
    fake.with(|state| assert!(state.resting.is_empty() && state.cancel_alls == 1));
}

#[test]
fn a_stalled_chain_reconnects_and_keeps_resting_orders() {
    let limits = Limits {
        silence: Duration::from_millis(300),
        ..limits()
    };
    let (fake, mut venue) = FakeGum::connect(State::default(), limits);
    venue.submit(buy("a")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    fake.with(|state| state.stalled = true);
    fake.wait(|state| state.connections >= 2);
    fake.with(|state| state.stalled = false);
    // Trading resumes on the new connection, with the old order still live.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        venue.cancel(cancel("a")).unwrap();
        match next(&mut venue) {
            OrderEvent::CancelAccepted { .. } => break,
            OrderEvent::CancelRejected {
                reason: RejectReason::Reconnecting(_) | RejectReason::NotSent(_),
                ..
            } => assert!(std::time::Instant::now() < deadline),
            other => panic!("{other:?}"),
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(fake.with(|state| state.cancel_alls), 0);
}

/// Gum took the request, and the chain never said what became of it.
#[test]
fn a_placement_that_never_lands_is_rejected_once_it_cannot() {
    let state = State {
        silent: true,
        ..State::default()
    };
    let limits = Limits {
        patience: Patience {
            answer: Duration::from_millis(300),
            landing: Duration::from_millis(900),
            ..patience()
        },
        ..limits()
    };
    let (fake, mut venue) = FakeGum::connect(state, limits);
    let sent = std::time::Instant::now();
    venue.submit(buy("lost")).unwrap();
    let OrderEvent::Rejected { reason, .. } = next(&mut venue) else {
        panic!("not rejected");
    };
    assert!(
        matches!(reason, RejectReason::Reconnecting(_)),
        "{reason:?}"
    );
    assert!(sent.elapsed() >= Duration::from_millis(900));
    // It looked in history from before the order was sent.
    fake.with(|state| {
        assert_eq!(state.connections, 2);
        let query = state.history_queries.last().unwrap();
        let time = |name: &str| -> u64 {
            let value = query.split(name).nth(1).unwrap();
            value.split('&').next().unwrap().parse().unwrap()
        };
        let (start, end) = (time("startTime="), time("endTime="));
        assert!((9..=14).contains(&(seconds() - start)), "{query}");
        assert_eq!(end - start, 20, "landing is under a second here");
    });
}

#[test]
fn a_recovery_that_drags_on_cancels_everything() {
    let limits = Limits {
        protect: Duration::from_millis(100),
        ..limits()
    };
    let (fake, mut venue) = FakeGum::connect(State::default(), limits);
    venue.submit(buy("a")).unwrap();
    assert!(matches!(next(&mut venue), OrderEvent::Accepted { .. }));
    // Recovery cannot read the position, while the order still rests.
    fake.with(|state| {
        state.lost = HashMap::from([("positions", 20)]);
        state.drop_socket();
    });
    assert!(matches!(next(&mut venue), OrderEvent::Expired { .. }));
    // Failed reads are no reason to give up a good connection.
    fake.with(|state| assert!(state.cancel_alls >= 1 && state.connections == 2));
}

#[test]
fn a_position_the_fills_do_not_explain_is_settled_or_fatal() {
    let limits = Limits {
        recovery: RecoveryLimits {
            settle: Duration::from_millis(500),
            ..limits().recovery
        },
        patience: Patience {
            position: Duration::from_millis(100),
            ..patience()
        },
        ..limits()
    };
    let (fake, mut venue) = FakeGum::connect(State::default(), limits);
    let position = json!({"symbol": "SOL", "side": "Bid", "size": "1", "isolated": false});
    // A difference that passes, as when a position outruns its fill.
    fake.with(|state| {
        state.push("positions", position.clone());
        let mut flat = position.clone();
        flat["size"] = json!("0");
        state.push("positions", flat);
    });
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(fake.with(|state| state.connections), 1);
    fake.with(|state| {
        state.positions = vec![position.clone()];
        state.push("positions", position);
    });
    let error = fatal_error(&mut venue);
    assert!(
        error.contains("unsettled") || error.contains("deadline"),
        "{error}"
    );
}

// ---------------------------------------------------------------------------
// The order state alone.

struct Book {
    orders: GumOrders,
    now: Instant,
}

impl Book {
    fn new(order_ttl: Option<u32>) -> Self {
        let setup = Setup {
            instrument: "GUM.SOLUSDCP".into(),
            account: ACCOUNT.to_string(),
            units: Units::new(&sol()).unwrap(),
            fees: FeeBps::new(0.5, 3.5).unwrap(),
            order_ttl,
            patience: patience(),
            position: 0,
            now: 1_000_000_000_000,
        };
        Self {
            orders: GumOrders::new(&sol(), setup),
            now: Instant::now(),
        }
    }

    fn submit(&mut self, request: &SubmitOrderRequest) -> u64 {
        let order = self.orders.submit(request, 1_001_000_000_000, self.now);
        order.unwrap().client_order_id
    }

    fn try_event(&mut self, event: Value) -> Result<Vec<OrderEvent>, ExecutionError> {
        let event = parse(event);
        let reaction = self.orders.on_event(&event, 5, self.now)?;
        assert!(!reaction.throttled);
        Ok(events(reaction.events))
    }

    #[track_caller]
    fn event(&mut self, event: Value) -> Vec<OrderEvent> {
        self.try_event(event).unwrap()
    }

    fn reply(&mut self, request: Request, error: &str) -> Reaction {
        self.orders.on_reply(request, Some(error), 5).unwrap()
    }

    /// Accept an order and return its ID.
    fn resting(&mut self, id: &str) -> u64 {
        let id = self.submit(&buy(id));
        assert_eq!(
            names(&self.event(event("Submit", id, json!({})))),
            ["accepted"]
        );
        id
    }

    fn cancel(&mut self, id: &str) {
        self.orders.request_cancel(&cancel(id)).unwrap();
        self.orders.next_cancel(self.now).unwrap();
    }
}

fn parse(event: Value) -> AccountEvent {
    serde_json::from_value(event).unwrap()
}

fn events(events: Vec<VenueEvent>) -> Vec<OrderEvent> {
    events.into_iter().map(|event| event.event).collect()
}

fn names(events: &[OrderEvent]) -> Vec<&'static str> {
    events
        .iter()
        .map(|event| match event {
            OrderEvent::Accepted { .. } => "accepted",
            OrderEvent::Rejected { .. } => "rejected",
            OrderEvent::CancelAccepted { .. } => "cancel accepted",
            OrderEvent::CancelRejected { .. } => "cancel rejected",
            OrderEvent::Expired { .. } => "expired",
            OrderEvent::Filled {
                left_book: true, ..
            } => "last fill",
            OrderEvent::Filled { .. } => "fill",
            OrderEvent::GroupFill { .. } => "group fill",
        })
        .collect()
}

#[test]
fn an_ioc_ends_with_whatever_it_did_not_fill() {
    for request in iocs("ioc") {
        // No match.
        let mut book = Book::new(None);
        let id = book.submit(&request);
        let found = book.event(canceled(id, 150, "ImmediateOrCancel"));
        assert_eq!(names(&found), ["accepted", "expired"]);
        assert!(!book.orders.any_open());

        // A partial fill, as the taker, in either order.
        for fill_first in [true, false] {
            let mut book = Book::new(None);
            let id = book.submit(&request);
            let mut messages = [
                fill(id, "s", 50, ACCOUNT),
                canceled(id, 100, "ImmediateOrCancel"),
            ];
            if !fill_first {
                messages.reverse();
            }
            let found: Vec<_> = messages
                .into_iter()
                .flat_map(|message| book.event(message))
                .collect();
            assert_eq!(names(&found), ["accepted", "fill", "expired"]);
            let OrderEvent::Filled {
                liquidity,
                fee_quote,
                ..
            } = found[1]
            else {
                unreachable!()
            };
            assert_eq!(liquidity, FillLiquidity::Aggressive);
            assert!((fee_quote - 50.0 * 3.5 / 10_000.0).abs() < 1e-12);
            assert!(!book.orders.any_open());
        }

        // A full fill needs no cancel to end the order.
        let mut book = Book::new(None);
        let id = book.submit(&request);
        assert_eq!(
            names(&book.event(fill(id, "s", 150, ACCOUNT))),
            ["accepted", "last fill"]
        );
        assert!(!book.orders.any_open());
    }
}

#[test]
fn an_ioc_accepted_without_an_outcome_goes_overdue() {
    let mut book = Book::new(None);
    let [ioc, _] = iocs("ioc");
    let id = book.submit(&ioc);
    book.event(event("Submit", id, json!({})));
    let resting = book.submit(&buy("resting"));
    book.event(event("Submit", resting, json!({})));
    let late = book.now + patience().answer;
    let reason = book.orders.overdue(late).unwrap();
    assert!(reason.contains("order ioc"), "{reason}");
    let found = book.event(canceled(id, 150, "ImmediateOrCancel"));
    assert_eq!(names(&found), ["expired"]);
    assert_eq!(
        book.orders.overdue(late),
        None,
        "a resting order owes nothing"
    );
}

#[test]
fn a_chain_error_rejects_the_placement_by_its_cause() {
    for (error, matches) in [
        (
            "PostOnlyOrderWouldMatch",
            (|reason| matches!(reason, RejectReason::PostOnlyWouldCross(_)))
                as fn(&RejectReason) -> bool,
        ),
        (
            "InsufficientMargin",
            |reason| matches!(reason, RejectReason::VenueError(why) if why.contains("InsufficientMargin")),
        ),
    ] {
        let mut book = Book::new(None);
        let id = book.submit(&buy("a"));
        let found = book.event(event("Error", id, json!({"error": error, "market": null})));
        let [OrderEvent::Rejected { reason, .. }] = &found[..] else {
            panic!("{found:?}");
        };
        assert!(matches(reason), "{reason:?}");
        assert!(!book.orders.any_open());
        // The answer to some other cancel says nothing about the placement.
        let other = book.submit(&buy("b"));
        let missing = event("Error", other, json!({"error": "OrderNotFound"}));
        assert!(book.event(missing).is_empty() && book.orders.any_open());
        // Gum then says it placed the first order after all.
        assert!(book.try_event(event("Submit", id, json!({}))).is_err());
    }
}

#[test]
fn a_cancel_that_loses_to_a_fill_waits_for_the_fill() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    book.cancel("a");
    // A second cancel while one is pending sends nothing.
    book.orders.request_cancel(&cancel("a")).unwrap();
    assert!(book.orders.next_cancel(book.now).is_none());
    let not_found = event("Error", id, json!({"error": "OrderNotFound"}));
    assert!(book.event(not_found).is_empty());
    assert!(book.orders.overdue(book.now + patience().answer).is_some());
    let found = book.event(fill(id, "s", 150, Pubkey([1; 32])));
    assert_eq!(names(&found), ["last fill"]);
}

/// Gum pushes a closed position once, usually just before the fill's event.
#[test]
fn a_fill_catches_up_with_the_position_pushed_before_it() {
    let mut book = Book::new(None);
    let push = |book: &mut Book, side: &str, size: &str| {
        let row = json!({"symbol": "SOL", "side": side, "size": size, "isolated": false});
        let row = serde_json::from_value(row).unwrap();
        book.orders.on_position(&row, book.now).unwrap();
    };
    let bought = book.resting("bought");
    push(&mut book, "Bid", "0.5");
    let late = book.now + patience().position;
    book.now += Duration::from_secs(2);
    push(&mut book, "Bid", "0.5");
    assert!(book.orders.overdue(late).unwrap().contains("differed"));
    book.event(fill(bought, "s", 50, Pubkey([1; 32])));
    assert_eq!(book.orders.overdue(late), None);
    // Gum repeats an open position, so silence can mean that it closed.
    let silent = book.now + patience().position;
    assert!(
        book.orders
            .overdue(silent)
            .unwrap()
            .contains("not confirmed")
    );

    let sold = book.submit(&SubmitOrderRequest {
        side: Side::Sell,
        quantity: 0.5,
        ..buy("sold")
    });
    push(&mut book, "", "0");
    let late = book.now + patience().position;
    book.event(fill(sold, "t", 30, Pubkey([1; 32])));
    assert!(book.orders.overdue(late).is_some(), "0.2 is unexplained");
    book.event(fill(sold, "u", 20, Pubkey([1; 32])));
    assert_eq!(book.orders.overdue(late), None);
    assert_eq!(book.orders.overdue(late + patience().position), None);
}

#[test]
fn a_cancel_that_stays_rate_limited_goes_overdue() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    book.cancel("a");
    let due = book.now + patience().answer;
    for _ in 0..3 {
        book.now += Duration::from_secs(1);
        assert!(book.reply(Request::Cancel(id), "Server busy").throttled);
        assert!(book.orders.next_cancel(book.now).is_some());
    }
    assert!(book.orders.overdue(due).unwrap().contains("order a"));
}

#[test]
fn history_is_read_only_around_the_orders_it_must_explain() {
    let book = Book::new(None);
    let wanted = |seconds: &[u64]| seconds.iter().map(|at| at * 1_000_000_000).collect();
    let windows = |seconds: &[u64]| Recovery::history_windows(&book.orders, &wanted(seconds));
    assert_eq!(windows(&[]), []);
    // 60 s to land, and 10 s for clocks that disagree.
    assert_eq!(
        windows(&[1_000, 1_050, 9_000]),
        [(990, 1_120), (8_990, 9_070)]
    );
}

#[test]
fn a_refused_cancel_can_be_sent_again() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    for chain in [true, false] {
        book.cancel("a");
        let found = if chain {
            book.event(event("Error", id, json!({"error": "InvalidSubaccount"})))
        } else {
            events(book.reply(Request::Cancel(id), "Invalid signature").events)
        };
        assert_eq!(names(&found), ["cancel rejected"]);
        assert_eq!(book.orders.overdue(book.now + patience().answer), None);
    }
    book.cancel("a");
    // The first of two identical requests still stands.
    assert!(
        book.reply(Request::Cancel(id), "Duplicate signature")
            .events
            .is_empty()
    );
    assert_eq!(
        names(&book.event(canceled(id, 150, "UserRequest"))),
        ["cancel accepted"]
    );
}

#[test]
fn a_cancel_event_waits_for_fills_still_on_their_way() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    book.cancel("a");
    assert!(book.event(canceled(id, 100, "UserRequest")).is_empty());
    assert_eq!(
        book.orders.request_cancel(&cancel("a")),
        Err(RejectReason::OrderAlreadyFilled)
    );
    assert!(book.orders.overdue(book.now + patience().answer).is_some());
    let found = book.event(fill(id, "s", 50, Pubkey([1; 32])));
    assert_eq!(names(&found), ["fill", "cancel accepted"]);
}

#[test]
fn repeated_and_late_events_count_once() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    let first = fill(id, "s", 50, Pubkey([1; 32]));
    assert_eq!(names(&book.event(first.clone())), ["fill"]);
    assert!(book.event(first.clone()).is_empty());
    // The same transaction, matched against another taker order.
    let mut second = first.clone();
    second["takerSeqNum"] = json!(4);
    assert_eq!(names(&book.event(second)), ["fill"]);
    assert_eq!(
        names(&book.event(canceled(id, 50, "Eviction"))),
        ["expired"]
    );
    for late in [
        first,
        canceled(id, 50, "Eviction"),
        event("Submit", id, json!({})),
        event("Error", id, json!({"error": "OrderNotFound"})),
    ] {
        assert!(book.event(late).is_empty());
    }
    // But a fill beyond what closed the order is a contradiction.
    assert!(
        book.try_event(fill(id, "new", 10, Pubkey([1; 32])))
            .is_err()
    );
}

#[test]
fn only_events_that_concern_the_strategy_matter() {
    let mut book = Book::new(None);
    let elsewhere = |mut event: Value| {
        event["market"] = json!("BTC");
        event
    };
    let taker = Pubkey([1; 32]);
    for ignored in [
        // Another market, an unknown cancel, and one from before startup.
        elsewhere(fill(7, "s", 5, taker)),
        elsewhere(event("Submit", 7, json!({}))),
        canceled(7, 5, "UserRequest"),
        event("Error", 7, json!({"error": "OrderNotFound"})),
        event("Submit", 7, json!({"timestamp": 1_000})),
        event(
            "Fill",
            7,
            json!({"timestamp": 1_000, "signature": "s", "baseLots": 5,
                                "pricePerLot": 9, "taker": taker}),
        ),
        json!({"action": "Deposit", "signature": "s", "timestamp": 2_000, "amount": 5}),
    ] {
        assert!(book.event(ignored.clone()).is_empty(), "{ignored}");
    }
    // Something else is trading this account in our market.
    book.resting("first");
    let unused = 1_000_500_000_000;
    for foreign in [
        fill(7, "s", 5, taker),
        event("Submit", 7, json!({})),
        event("Submit", 0, json!({"market": sol().market_address})),
        // An ID this session could have used, but did not.
        event("Submit", unused, json!({})),
    ] {
        assert!(book.try_event(foreign.clone()).is_err(), "{foreign}");
    }
    // And a liquidation is no time to keep quoting.
    let id = book.resting("a");
    assert!(book.try_event(canceled(id, 150, "Liquidation")).is_err());
}

#[test]
fn resting_orders_carry_the_configured_lifetime() {
    use super::signing::Lifetime;
    let submit = |ttl, request: &SubmitOrderRequest| {
        let mut book = Book::new(ttl);
        let order = book.orders.submit(request, 1, book.now).unwrap();
        (order.lifetime, order.post_only)
    };
    assert_eq!(submit(None, &buy("a")), (Lifetime::GoodTilCanceled, true));
    assert_eq!(submit(Some(30), &buy("a")), (Lifetime::Seconds(30), true));
    for ioc in iocs("a") {
        assert_eq!(submit(Some(30), &ioc), (Lifetime::ImmediateOrCancel, false));
    }
}

#[test]
fn an_order_gum_cannot_take_is_refused_here() {
    let mut book = Book::new(None);
    let [ioc, _] = iocs("post-only-ioc");
    for request in [
        SubmitOrderRequest {
            post_only: true,
            ..ioc
        },
        SubmitOrderRequest {
            instrument: "GUM.BTCUSDCP".into(),
            ..buy("other")
        },
    ] {
        let refused = book.orders.submit(&request, 1, book.now);
        assert!(matches!(refused, Err(RejectReason::InvalidOrder(_))));
    }
    book.submit(&buy("twice"));
    let refused = book.orders.submit(&buy("twice"), 1, book.now);
    assert!(matches!(refused, Err(RejectReason::InvalidOrder(_))));
}

#[test]
fn client_order_ids_are_the_time_and_never_repeat() {
    let mut book = Book::new(None);
    let ids: Vec<u64> = ["a", "b", "c"].map(|id| book.submit(&buy(id))).to_vec();
    assert_eq!(
        ids,
        [1_001_000_000_000, 1_001_000_000_001, 1_001_000_000_002]
    );
}

// ---------------------------------------------------------------------------
// Recovery's accounting alone.

struct Settling {
    book: Book,
    recovery: Recovery,
}

impl Settling {
    fn new(book: Book) -> Self {
        let deadline = Instant::now() + Duration::from_secs(60);
        let recovery = Recovery::start(&book.orders, deadline).unwrap();
        Self { book, recovery }
    }

    fn read(
        &mut self,
        resting: Value,
        history: Value,
        evidence: Vec<Value>,
    ) -> Result<Vec<OrderEvent>, ExecutionError> {
        let resting: Vec<OpenOrder> = serde_json::from_value(resting).unwrap();
        let history: Vec<HistoryOrder> = serde_json::from_value(history).unwrap();
        let evidence = evidence
            .into_iter()
            .map(|event| Evidence::Event(Box::new(parse(event))));
        let events_found = self.recovery.reconcile(
            &mut self.book.orders,
            self.book.now,
            &resting,
            &history,
            evidence,
            5,
        )?;
        Ok(events(events_found))
    }

    /// Confirm the position and finish.
    fn finish(&mut self, position: i128) -> Vec<OrderEvent> {
        assert_eq!(self.recovery.episode.step, Some(Step::Position));
        self.recovery.position(position).unwrap();
        assert_eq!(self.recovery.episode.step, Some(Step::Drain));
        let found = self.recovery.drain(&mut self.book.orders, 5).unwrap();
        assert_eq!(self.recovery.episode.step, None);
        events(found)
    }
}

fn history_fill(signature: &str, size: &str, price: &str, role: &str) -> Value {
    json!({"signature": signature, "type": "fill", "timestamp": 1_002, "size": size,
           "price": price, "fee": "0", "role": role})
}

/// Order history lists fills by transaction, the stream one by one.
#[test]
fn fills_from_history_and_the_stream_count_once() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    let taker = Pubkey([1; 32]);
    let stream = |sequence: u64, lots| {
        let mut event = fill(id, "s", lots, taker);
        event["takerSeqNum"] = json!(sequence);
        event
    };
    assert_eq!(names(&book.event(stream(1, 20))), ["fill"]);
    let mut settling = Settling::new(book);
    // The transaction filled 0.5 in all: 0.2 we know of, and 0.3 we missed.
    let transactions = json!([
        history_fill("s", "0.2", "100", "maker"),
        history_fill("s", "0.3", "101", "maker"),
    ]);
    let found = settling
        .read(
            json!([resting_row(id, "1.5", "1")]),
            json!([history_row(id, "0.5", "partially_filled", transactions)]),
            vec![],
        )
        .unwrap();
    let [
        OrderEvent::Filled {
            price,
            quantity,
            timestamp,
            ..
        },
    ] = found[..]
    else {
        panic!("{found:?}");
    };
    assert_eq!((quantity, timestamp), (0.3, 1_002_000_000_000));
    assert!((price - 101.0).abs() < 1e-9, "{price}");
    assert!(settling.finish(50).is_empty());
    // The stream catches up, and then moves on.
    let mut book = settling.book;
    assert!(book.event(stream(2, 30)).is_empty());
    assert_eq!(names(&book.event(fill(id, "t", 100, taker))), ["last fill"]);
}

#[test]
fn one_transaction_can_fill_two_of_our_orders() {
    let mut book = Book::new(None);
    let ids = [book.resting("a"), book.resting("b")];
    let mut settling = Settling::new(book);
    let rows = ids.map(|id| {
        let transactions = json!([history_fill("s", "1.5", "100", "maker")]);
        history_row(id, "1.5", "filled", transactions)
    });
    let found = settling.read(json!([]), json!(rows), vec![]).unwrap();
    assert_eq!(names(&found), ["last fill", "last fill"]);
    assert!(settling.finish(300).is_empty());
}

#[test]
fn a_canceled_order_settles_with_its_total() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    book.cancel("a");
    let mut settling = Settling::new(book);
    // The cancel is indexed before the fill, so the fill is still missing.
    let row = |transactions| {
        json!([history_row(
            id,
            "0.5",
            "partially_filled_cancelled",
            transactions
        )])
    };
    let cancel = json!({"signature": "c", "type": "cancel", "timestamp": 1_003});
    let found = settling
        .read(json!([]), row(json!([cancel])), vec![])
        .unwrap();
    assert!(found.is_empty());
    assert_eq!(settling.recovery.episode.step, Some(Step::Read));
    let transactions = json!([cancel, history_fill("s", "0.5", "100", "taker")]);
    let found = settling.read(json!([]), row(transactions), vec![]).unwrap();
    assert_eq!(names(&found), ["fill", "cancel accepted"]);
    let OrderEvent::CancelAccepted { timestamp, .. } = found[1] else {
        unreachable!()
    };
    assert_eq!(timestamp, 1_003_000_000_000);
    assert!(settling.finish(50).is_empty());
}

#[test]
fn a_cancel_that_was_lost_is_handed_back() {
    let mut book = Book::new(None);
    let id = book.resting("a");
    book.cancel("a");
    let mut settling = Settling::new(book);
    let resting = json!([resting_row(id, "1.5", "1.5")]);
    assert!(
        settling
            .read(resting, json!([]), vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(names(&settling.finish(0)), ["cancel rejected"]);
    settling.book.cancel("a");
}

#[test]
fn events_from_the_lost_connection_settle_orders_too() {
    let mut book = Book::new(None);
    let filled = book.submit(&buy("filled"));
    let crossed = book.submit(&buy("crossed"));
    let mut settling = Settling::new(book);
    let found = settling
        .read(
            json!([]),
            json!([]),
            vec![
                fill(filled, "s", 150, Pubkey([1; 32])),
                event(
                    "Error",
                    crossed,
                    json!({"error": "PostOnlyOrderWouldMatch"}),
                ),
            ],
        )
        .unwrap();
    assert_eq!(names(&found), ["accepted", "last fill", "rejected"]);
    assert!(settling.finish(150).is_empty());
}

#[test]
fn a_silent_placement_is_written_off_only_when_it_cannot_land() {
    let mut book = Book::new(None);
    let id = book.submit(&buy("a"));
    let mut settling = Settling::new(book);
    assert!(
        settling
            .read(json!([]), json!([]), vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(settling.recovery.episode.step, Some(Step::Read));
    settling.book.now += patience().landing + Duration::from_millis(1);
    // It rests after all, so its time does not matter.
    let resting = json!([resting_row(id, "1.5", "1.5")]);
    assert_eq!(
        names(&settling.read(resting, json!([]), vec![]).unwrap()),
        ["accepted"]
    );

    let mut book = Book::new(None);
    book.submit(&buy("a"));
    let mut settling = Settling::new(book);
    settling.book.now += patience().landing + Duration::from_millis(1);
    let found = settling.read(json!([]), json!([]), vec![]).unwrap();
    let [
        OrderEvent::Rejected {
            reason: RejectReason::Reconnecting(_),
            ..
        },
    ] = &found[..]
    else {
        panic!("{found:?}");
    };
}

#[test]
fn recovery_stops_on_evidence_it_cannot_explain() {
    type Reading = fn(u64) -> (Value, Value);
    let readings: [(Reading, &str); 6] = [
        (
            |id| (json!([resting_row(id - 1, "1", "1")]), json!([])),
            "did not place",
        ),
        (
            |_| (json!([resting_row(7, "1", "1")]), json!([])),
            "did not place",
        ),
        (
            |id| {
                let mut row = resting_row(id, "1.5", "1.5");
                row["isolated"] = json!(true);
                (json!([row]), json!([]))
            },
            "did not place",
        ),
        (
            |id| (json!([resting_row(id, "2", "2")]), json!([])),
            "was placed with",
        ),
        (
            |id| {
                let mut row = history_row(id, "0", "cancelled", json!([]));
                row["originalSize"] = json!("2");
                (json!([]), json!([row]))
            },
            "not the size",
        ),
        (
            |id| {
                (
                    json!([]),
                    json!([history_row(id, "0", "liquidated", json!([]))]),
                )
            },
            "liquidated",
        ),
    ];
    for (reading, expected) in readings {
        let mut book = Book::new(None);
        let id = book.resting("a");
        let mut settling = Settling::new(book);
        let (resting, history) = reading(id);
        let error = settling.read(resting, history, vec![]).unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
}

/// The open orders can lag the events that closed one of them.
#[test]
fn a_stale_book_is_read_again() {
    let mut book = Book::new(None);
    let gone = book.resting("gone");
    let kept = book.resting("kept");
    book.event(canceled(gone, 150, "Eviction"));
    let mut settling = Settling::new(book);
    let row = |id| resting_row(id, "1.5", "1.5");
    let stale = json!([row(gone), row(kept)]);
    assert!(settling.read(stale, json!([]), vec![]).unwrap().is_empty());
    assert_eq!(settling.recovery.episode.step, Some(Step::Read));
    assert!(
        settling
            .read(json!([row(kept)]), json!([]), vec![])
            .unwrap()
            .is_empty()
    );
    // An event during the position read sends it back to the book.
    settling.recovery.episode.invalidate().unwrap();
    assert_eq!(settling.recovery.episode.step, Some(Step::Read));
    settling.recovery.episode.lost().unwrap();
    settling.recovery.episode.reply(Reply::Connected).unwrap();
    assert!(
        settling
            .read(json!([row(kept)]), json!([]), vec![])
            .unwrap()
            .is_empty()
    );
    assert!(settling.finish(0).is_empty());
}

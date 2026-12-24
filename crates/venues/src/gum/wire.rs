//! Gum's WebSocket messages: the signed requests the worker sends, and the
//! blockhashes, account events, positions and replies it reads.

use super::rest::{Position, client_order_id};
use super::signing::{self, Lifetime, Place};
use crate::solana::{Pubkey, SolanaSigner};
use crate::worker::Stamp;
use monte_core::{Side, Timestamp};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fmt::Write as _;

/// An event sent this long after its chain time is a replay, so its send time
/// says nothing about when it happened.
const PROMPT_MS: u64 = 3_000;

/// Who signs, and for which account: the part every request repeats.
pub(super) struct Sender {
    pub signer: SolanaSigner,
    pub subaccount_id: u8,
    pub symbol: String,
    pub account: Pubkey,
    /// `"pubkey":"..."` and the tail shared by every action, written once.
    pubkey_text: String,
    account_text: String,
}

/// A posted request, named by the order it is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Request {
    Place(u64),
    Cancel(u64),
}

impl Request {
    fn parse(id: &str) -> Option<Self> {
        let (kind, id) = id.split_at_checked(1)?;
        let id = id.parse().ok()?;
        match kind {
            "p" => Some(Self::Place(id)),
            "c" => Some(Self::Cancel(id)),
            _ => None,
        }
    }
}

/// One order in the units it is signed in, and as the JSON numbers beside it.
pub(super) struct NewOrder {
    pub client_order_id: u64,
    pub side: Side,
    pub post_only: bool,
    pub lifetime: Lifetime,
    pub price_lots: u64,
    pub base_lots: u64,
    pub price_text: String,
    pub quantity_text: String,
}

impl Sender {
    pub(super) fn new(
        signer: SolanaSigner,
        account: Pubkey,
        subaccount_id: u8,
        symbol: String,
    ) -> Self {
        Self {
            pubkey_text: signer.pubkey().to_string(),
            account_text: account.to_string(),
            signer,
            subaccount_id,
            symbol,
            account,
        }
    }

    fn finish(&self, mut message: String, blockhash: &Pubkey, data: &[u8]) -> String {
        let signature = signing::sign(&self.signer, blockhash, data);
        let _ = write!(
            message,
            r#","subaccountId":{},"symbol":"{}","tradingAccount":"{}","recentBlockhash":"{blockhash}","signature":"0:{signature}"}}}}}}"#,
            self.subaccount_id, self.symbol, self.account_text,
        );
        message
    }

    pub(super) fn place(&self, order: &NewOrder, blockhash: &Pubkey) -> String {
        let data = signing::place(&Place {
            subaccount_id: self.subaccount_id,
            symbol: &self.symbol,
            price_lots: order.price_lots,
            base_lots: order.base_lots,
            side: order.side,
            post_only: order.post_only,
            lifetime: order.lifetime,
            client_order_id: order.client_order_id,
        });
        let mut message = String::with_capacity(640);
        let _ = write!(
            message,
            r#"{{"method":"post","id":"p{id}","payload":{{"pubkey":"{}","action":{{"method":"place","side":"{}","orderType":"{}","price":{},"quantity":{},"reduceOnly":false,"clientOrderId":"{id}","timeInForce":"#,
            self.pubkey_text,
            match order.side {
                Side::Buy => "Bid",
                Side::Sell => "Ask",
            },
            if order.post_only { "postOnly" } else { "limit" },
            order.price_text,
            order.quantity_text,
            id = order.client_order_id,
        );
        let _ = match order.lifetime {
            Lifetime::GoodTilCanceled => message.write_str(r#""GTC""#),
            Lifetime::ImmediateOrCancel => message.write_str(r#""IOC""#),
            Lifetime::Seconds(seconds) => write!(message, r#"{{"Seconds":{seconds}}}"#),
        };
        self.finish(message, blockhash, &data)
    }

    pub(super) fn cancel(&self, client_order_id: u64, blockhash: &Pubkey) -> String {
        let data = signing::cancel(self.subaccount_id, &self.symbol, client_order_id);
        let mut message = String::with_capacity(512);
        let _ = write!(
            message,
            r#"{{"method":"post","id":"c{client_order_id}","payload":{{"pubkey":"{}","action":{{"method":"cancel","clientOrderId":"{client_order_id}""#,
            self.pubkey_text,
        );
        self.finish(message, blockhash, &data)
    }
}

/// An account event about an order. The others, such as deposits and
/// take-profit settings, are skipped: they use some of these names for fields
/// of other types.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub(super) struct AccountEvent {
    pub action: String,
    /// The transaction.
    pub signature: String,
    /// The symbol, or the market's address when Gum cannot resolve it.
    pub market: Option<String>,
    #[serde(deserialize_with = "client_order_id")]
    pub client_order_id: Option<u64>,
    pub base_lots: u64,
    pub price_per_lot: u64,
    pub taker: Option<String>,
    pub maker_order_id: Option<String>,
    pub taker_seq_num: Option<u64>,
    /// Chain time in whole seconds, or zero when the event has none.
    pub timestamp: u64,
    pub reason: Option<String>,
    pub error: Option<String>,
    /// When Gum sent the message, in milliseconds. From the envelope.
    #[serde(skip)]
    pub sent_ms: Option<u64>,
}

impl AccountEvent {
    /// The send time, which has milliseconds, unless the event is a replay.
    /// An `Error` event has only the send time.
    pub(super) fn stamp(&self, now: Timestamp) -> Stamp {
        if self.timestamp == 0 {
            return Stamp::from_ms(self.sent_ms, now);
        }
        let chain_ms = self.timestamp * 1_000;
        let prompt = self
            .sent_ms
            .filter(|&sent| sent >= chain_ms && sent - chain_ms <= PROMPT_MS);
        Stamp::from_ms(prompt.or(Some(chain_ms)), now)
    }
}

#[derive(Debug)]
pub(super) enum Message {
    Blockhash(Pubkey),
    Event(Box<AccountEvent>),
    Position(Position),
    /// Gum queued the request (`None`) or refused it.
    Reply(Request, Option<String>),
    Subscribed(String, Option<String>),
    /// A message Gum could not read.
    Error(String),
    Other,
}

pub(super) fn parse(text: &str) -> Result<Message, String> {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(rename = "type", borrow)]
        kind: Cow<'a, str>,
        #[serde(borrow)]
        data: Option<&'a RawValue>,
        ts: Option<u64>,
        message: Option<String>,
    }
    #[derive(Deserialize)]
    struct Action<'a> {
        #[serde(borrow)]
        action: Cow<'a, str>,
    }
    #[derive(Deserialize)]
    struct Blockhash {
        blockhash: Pubkey,
    }
    #[derive(Deserialize)]
    struct Reply<'a> {
        #[serde(borrow)]
        id: Cow<'a, str>,
        success: bool,
        error: Option<String>,
    }
    #[derive(Deserialize)]
    struct Subscription {
        #[serde(rename = "type")]
        kind: String,
    }
    #[derive(Deserialize)]
    struct Subscribed {
        subscription: Subscription,
        success: bool,
        error: Option<String>,
    }
    #[derive(Deserialize)]
    struct Failure {
        message: String,
    }

    fn data<'a, T: Deserialize<'a>>(kind: &str, raw: Option<&'a RawValue>) -> Result<T, String> {
        let raw = raw.ok_or_else(|| format!("Gum {kind} message without data"))?;
        serde_json::from_str(raw.get()).map_err(|error| format!("Gum {kind} message: {error}"))
    }

    let envelope: Envelope<'_> =
        serde_json::from_str(text).map_err(|error| format!("Gum sent invalid JSON: {error}"))?;
    let kind = envelope.kind.as_ref();
    Ok(match kind {
        "blockhash" => Message::Blockhash(data::<Blockhash>(kind, envelope.data)?.blockhash),
        "tradingAccountEvents" => {
            let action = data::<Action<'_>>(kind, envelope.data)?.action;
            if !matches!(action.as_ref(), "Submit" | "Fill" | "Cancel" | "Error") {
                return Ok(Message::Other);
            }
            let mut event: AccountEvent = data(kind, envelope.data)?;
            event.sent_ms = envelope.ts;
            Message::Event(Box::new(event))
        }
        "positions" => Message::Position(data(kind, envelope.data)?),
        "request" => {
            let reply: Reply<'_> = data(kind, envelope.data)?;
            match Request::parse(&reply.id) {
                None => Message::Other,
                Some(request) => {
                    let refusal = (!reply.success)
                        .then(|| reply.error.unwrap_or_else(|| "no reason given".to_owned()));
                    Message::Reply(request, refusal)
                }
            }
        }
        "subscription" => {
            let reply: Subscribed = data(kind, envelope.data)?;
            let refusal = (!reply.success)
                .then(|| reply.error.unwrap_or_else(|| "no reason given".to_owned()));
            Message::Subscribed(reply.subscription.kind, refusal)
        }
        // The reason is in `data`, as every payload is, but the docs show it
        // only as "in `message`".
        "error" => Message::Error(envelope.message.map_or_else(
            || data::<Failure>(kind, envelope.data).map(|failure| failure.message),
            Ok,
        )?),
        _ => Message::Other,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn sender() -> Sender {
        Sender::new(
            SolanaSigner::from_seed([7; 32]),
            Pubkey([5; 32]),
            1,
            "SOL".into(),
        )
    }

    fn order() -> NewOrder {
        NewOrder {
            client_order_id: 42,
            side: Side::Buy,
            post_only: true,
            lifetime: Lifetime::Seconds(30),
            price_lots: 100_250,
            base_lots: 150,
            price_text: "100.25".into(),
            quantity_text: "1.5".into(),
        }
    }

    /// The JSON and the signed bytes must describe the same order, since Gum
    /// rebuilds one from the other.
    #[test]
    fn requests_carry_the_fields_they_sign() {
        let blockhash = Pubkey([9; 32]);
        let sender = sender();
        let sent: Value = serde_json::from_str(&sender.place(&order(), &blockhash)).unwrap();
        let signature = signing::sign(
            &sender.signer,
            &blockhash,
            &signing::place(&Place {
                subaccount_id: 1,
                symbol: "SOL",
                price_lots: 100_250,
                base_lots: 150,
                side: Side::Buy,
                post_only: true,
                lifetime: Lifetime::Seconds(30),
                client_order_id: 42,
            }),
        );
        let common = |method: &str, signature: String| {
            json!({
                "method": method, "clientOrderId": "42", "subaccountId": 1, "symbol": "SOL",
                "tradingAccount": Pubkey([5; 32]), "recentBlockhash": blockhash,
                "signature": format!("0:{signature}"),
            })
        };
        let mut action = common("place", signature.to_string());
        for (field, value) in [
            ("side", json!("Bid")),
            ("orderType", json!("postOnly")),
            ("price", json!(100.25)),
            ("quantity", json!(1.5)),
            ("reduceOnly", json!(false)),
            ("timeInForce", json!({"Seconds": 30})),
        ] {
            action[field] = value;
        }
        let post = |id: &str, action: Value| {
            json!({"method": "post", "id": id,
                   "payload": {"pubkey": sender.signer.pubkey(), "action": action}})
        };
        assert_eq!(sent, post("p42", action));

        let sent: Value = serde_json::from_str(&sender.cancel(42, &blockhash)).unwrap();
        let data = signing::cancel(1, "SOL", 42);
        let signature = signing::sign(&sender.signer, &blockhash, &data);
        assert_eq!(sent, post("c42", common("cancel", signature.to_string())));
    }

    #[test]
    fn time_in_force_follows_the_lifetime() {
        for (lifetime, expected) in [
            (Lifetime::GoodTilCanceled, "GTC"),
            (Lifetime::ImmediateOrCancel, "IOC"),
        ] {
            let order = NewOrder {
                side: Side::Sell,
                post_only: false,
                lifetime,
                ..order()
            };
            let sent: Value =
                serde_json::from_str(&sender().place(&order, &Pubkey([9; 32]))).unwrap();
            let action = &sent["payload"]["action"];
            assert_eq!(action["timeInForce"], expected);
            assert_eq!(action["orderType"], "limit");
            assert_eq!(action["side"], "Ask");
        }
    }

    #[test]
    fn reads_the_documented_messages() {
        let blockhash = Pubkey([9; 32]);
        let text = json!({"type": "blockhash", "data": {"blockhash": blockhash}, "ts": 1});
        assert!(
            matches!(parse(&text.to_string()), Ok(Message::Blockhash(hash)) if hash == blockhash)
        );

        // The docs' own examples.
        let text = r#"{"type":"tradingAccountEvents","ts":1702656000450,"data":{"action":"Fill",
            "signature":"5eykt","market":"SOL","marketPubkey":"ABC123...","makerId":42,
            "taker":"DEF456...","baseLots":100,"pricePerLot":15000,"makerOrderId":"123456789",
            "takerSeqNum":456,"side":"Ask","timestamp":1702656000,"takerEntryPricePerLot":14500,
            "clientOrderId":"12345"}}"#;
        let Ok(Message::Event(event)) = parse(text) else {
            panic!("not an event");
        };
        assert_eq!(
            (event.client_order_id, event.base_lots, event.price_per_lot),
            (Some(12345), 100, 15000)
        );
        assert_eq!(event.stamp(7), Stamp::Venue(1_702_656_000_450_000_000));

        let text = r#"{"type":"tradingAccountEvents","ts":1702656000450,"data":{"action":"Error",
            "signature":"5eykt","error":"PostOnlyOrderWouldMatch","clientOrderId":null}}"#;
        let Ok(Message::Event(event)) = parse(text) else {
            panic!("not an event");
        };
        assert_eq!(event.error.as_deref(), Some("PostOnlyOrderWouldMatch"));
        // A take-profit that Gum removed. Its `reason` is a number.
        let text = r#"{"type":"tradingAccountEvents","ts":1702656000450,"data":{"signature":"5eykt",
            "action":"ConditionalOrderCancel","market":"SOL","internalId":3,"reason":0,
            "timestamp":1702656000}}"#;
        assert!(matches!(parse(text), Ok(Message::Other)));
        assert_eq!(event.client_order_id, None);
        assert_eq!(event.stamp(7), Stamp::Venue(1_702_656_000_450_000_000));

        for (data, expected) in [
            (
                json!({"id": "p7", "success": true}),
                Some((Request::Place(7), None)),
            ),
            (
                json!({"id": "c7", "success": false, "error": "Rate limit exceeded"}),
                Some((Request::Cancel(7), Some("Rate limit exceeded".to_owned()))),
            ),
            (
                json!({"id": "ping", "success": true, "data": {"pong": true}}),
                None,
            ),
        ] {
            let text = json!({"type": "request", "data": data}).to_string();
            let found = match parse(&text).unwrap() {
                Message::Reply(request, refusal) => Some((request, refusal)),
                _ => None,
            };
            assert_eq!(found, expected);
        }

        let text = json!({"type": "subscription", "data": {"method": "subscribe",
            "subscription": {"type": "blockhash"}, "success": false, "error": "no"}});
        assert!(matches!(
            parse(&text.to_string()),
            Ok(Message::Subscribed(kind, Some(error))) if kind == "blockhash" && error == "no"
        ));
        for text in [
            r#"{"type":"error","data":{"message":"Field too long"}}"#,
            r#"{"type":"error","message":"Field too long"}"#,
        ] {
            assert!(matches!(parse(text), Ok(Message::Error(why)) if why == "Field too long"));
        }
        assert!(matches!(
            parse(r#"{"type":"trades","data":{}}"#),
            Ok(Message::Other)
        ));
        assert!(parse("not json").is_err());
        assert!(parse(r#"{"type":"positions","data":{"symbol":"SOL"}}"#).is_err());
    }

    /// After a server restart, events arrive long after they happened.
    #[test]
    fn a_replayed_event_keeps_its_chain_time() {
        let event = |sent_ms| AccountEvent {
            timestamp: 100,
            sent_ms,
            ..AccountEvent::default()
        };
        let second = Stamp::Venue(100_000_000_000);
        assert_eq!(event(Some(103_000)).stamp(1), Stamp::Venue(103_000_000_000));
        assert_eq!(event(Some(103_001)).stamp(1), second);
        assert_eq!(event(Some(99_999)).stamp(1), second);
        assert_eq!(event(None).stamp(1), second);
    }
}

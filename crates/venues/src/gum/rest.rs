//! Gum's account over HTTP: what the order-entry worker reads at startup and
//! after a disconnect, and the cancel-all it sweeps with. Account reads need
//! no signature: anyone who knows an address can read it.

use super::units::Units;
use super::{VENUE, signing};
use crate::evm::EvmError;
use crate::solana::{Pubkey, SolanaSigner};
use crate::wallet_balances::WalletBalance;
use monte_execution::FeeBps;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::time::Duration;

const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
/// The most rows one `orderHistory` page returns.
const HISTORY_PAGE: usize = 500;

/// A `clientOrderId`: decimal text, `"0"` or null when the order has none.
pub(super) fn client_order_id<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Id<'a> {
        Number(u64),
        #[serde(borrow)]
        Text(Cow<'a, str>),
    }
    let id = match Option::<Id<'de>>::deserialize(d)? {
        None => return Ok(None),
        Some(Id::Number(id)) => id,
        Some(Id::Text(text)) => text.parse().map_err(serde::de::Error::custom)?,
    };
    Ok((id != 0).then_some(id))
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Account {
    pub pubkey: Pubkey,
    pub subaccount_id: u8,
    pub isolated: bool,
    #[serde(default)]
    data: Option<AccountData>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountData {
    token_balance: i64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OpenOrder {
    pub symbol: String,
    pub order_id: String,
    #[serde(default, deserialize_with = "client_order_id")]
    pub client_order_id: Option<u64>,
    pub initial_size: String,
    pub remaining_size: String,
    #[serde(default)]
    pub isolated: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct HistoryOrder {
    #[serde(default, deserialize_with = "client_order_id")]
    pub client_order_id: Option<u64>,
    pub original_size: String,
    pub filled_size: String,
    pub status: String,
    #[serde(default)]
    pub transactions: Vec<HistoryTransaction>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct HistoryTransaction {
    pub signature: String,
    #[serde(rename = "type")]
    pub kind: String,
    /// Whole seconds.
    pub timestamp: u64,
    pub price: Option<String>,
    pub size: Option<String>,
    pub fee: Option<String>,
    pub role: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Position {
    pub symbol: String,
    pub side: String,
    pub size: String,
    #[serde(default)]
    pub isolated: bool,
}

impl Position {
    /// Signed base lots, positive when long.
    pub(super) fn lots(&self, units: &Units) -> Result<i128, String> {
        let lots = i128::from(units.parse_quantity(&self.size)?);
        match self.side.as_str() {
            // A closed position, whose side means nothing.
            _ if lots == 0 => Ok(0),
            "Bid" => Ok(lots),
            "Ask" => Ok(-lots),
            side => Err(format!("Gum position with side {side:?}")),
        }
    }
}

/// The account's cross-margin position in `symbol`. No row means none.
pub(super) fn position_lots(
    positions: &[Position],
    symbol: &str,
    units: &Units,
) -> Result<i128, String> {
    positions
        .iter()
        .filter(|row| row.symbol == symbol && !row.isolated)
        .try_fold(0, |total, row| Ok(total + row.lots(units)?))
}

#[derive(Clone)]
pub(super) struct Rest {
    http: reqwest::Client,
    url: String,
}

impl Rest {
    pub(super) fn new(url: &str) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .map_err(|error| format!("{VENUE} HTTP client: {error}"))?;
        Ok(Self {
            http,
            url: url.trim_end_matches('/').to_owned(),
        })
    }

    async fn send<T: DeserializeOwned>(
        &self,
        what: &str,
        request: reqwest::RequestBuilder,
    ) -> Result<T, String> {
        let failed = |error: reqwest::Error| format!("Gum {what}: {}", error.without_url());
        let response = request.send().await.map_err(failed)?;
        let status = response.status();
        let body = response.text().await.map_err(failed)?;
        if !status.is_success() {
            let reason = body.chars().take(300).collect::<String>();
            return Err(format!("Gum {what} HTTP {status}: {reason}"));
        }
        serde_json::from_str(&body).map_err(|error| format!("Gum {what}: {error}"))
    }

    fn get(&self, path: &str) -> reqwest::RequestBuilder {
        self.http.get(format!("{}{path}", self.url))
    }

    pub(super) async fn blockhash(&self) -> Result<Pubkey, String> {
        #[derive(Deserialize)]
        struct Latest {
            blockhash: Pubkey,
        }
        let latest: Latest = self.send("blockhash", self.get("/blockhash")).await?;
        Ok(latest.blockhash)
    }

    /// The wallet's subaccounts, and the isolated-margin accounts under them.
    pub(super) async fn accounts(&self, wallet: &Pubkey) -> Result<Vec<Account>, String> {
        #[derive(Deserialize)]
        struct Accounts {
            accounts: Vec<Account>,
        }
        let request = self
            .get("/tradingAccount")
            .header("X-PUBKEY", wallet.to_string());
        let found: Accounts = self.send("trading accounts", request).await?;
        Ok(found.accounts)
    }

    pub(super) async fn open_orders(&self, account: &Pubkey) -> Result<Vec<OpenOrder>, String> {
        let request = self.get(&format!("/tradingAccount/{account}/orders"));
        self.send("open orders", request).await
    }

    pub(super) async fn positions(&self, account: &Pubkey) -> Result<Vec<Position>, String> {
        let request = self.get(&format!("/tradingAccount/{account}/positions"));
        self.send("positions", request).await
    }

    async fn history_page(
        &self,
        account: &Pubkey,
        symbol: &str,
        window: Option<(u64, u64)>,
        offset: usize,
    ) -> Result<Vec<HistoryOrder>, String> {
        #[derive(Deserialize)]
        struct History {
            orders: Vec<HistoryOrder>,
        }
        let mut request = self
            .get(&format!("/tradingAccount/{account}/orderHistory"))
            .query(&[("symbol", symbol)])
            .query(&[("limit", HISTORY_PAGE), ("offset", offset)]);
        if let Some((start, end)) = window {
            request = request.query(&[("startTime", start), ("endTime", end)]);
        }
        let found: History = self.send("order history", request).await?;
        Ok(found.orders)
    }

    /// The account's latest orders in `symbol`.
    pub(super) async fn recent_history(
        &self,
        account: &Pubkey,
        symbol: &str,
    ) -> Result<Vec<HistoryOrder>, String> {
        self.history_page(account, symbol, None, 0).await
    }

    /// The orders in `wanted`, each created within one of `windows` (first and
    /// last chain second). One can be missing: Gum indexes an order a moment
    /// after it lands.
    pub(super) async fn find_orders(
        &self,
        account: &Pubkey,
        symbol: &str,
        windows: Vec<(u64, u64)>,
        mut wanted: BTreeSet<u64>,
    ) -> Result<Vec<HistoryOrder>, String> {
        let mut found = Vec::new();
        for window in windows {
            let mut offset = 0;
            loop {
                let rows = self
                    .history_page(account, symbol, Some(window), offset)
                    .await?;
                offset += HISTORY_PAGE;
                let last = rows.len() < HISTORY_PAGE;
                found.extend(
                    rows.into_iter()
                        .filter(|row| row.client_order_id.is_some_and(|id| wanted.remove(&id))),
                );
                if wanted.is_empty() {
                    return Ok(found);
                }
                if last {
                    break;
                }
            }
        }
        Ok(found)
    }

    /// The markets in which the account has a take-profit or stop-loss armed,
    /// which places an order of its own when it triggers.
    pub(super) async fn armed_triggers(&self, account: &Pubkey) -> Result<Vec<String>, String> {
        #[derive(Deserialize)]
        struct Trigger {
            symbol: String,
        }
        let request = self.get(&format!("/tradingAccount/{account}/conditionalOrders"));
        let triggers: Vec<Trigger> = self.send("take-profit settings", request).await?;
        Ok(triggers.into_iter().map(|row| row.symbol).collect())
    }

    /// Cancel every order of the subaccount in `symbol`. Success means Gum
    /// queued the action, not that the orders are gone.
    pub(super) async fn cancel_all(
        &self,
        signer: &SolanaSigner,
        account: &Pubkey,
        subaccount_id: u8,
        symbol: &str,
    ) -> Result<(), String> {
        let blockhash = self.blockhash().await?;
        let signature = signing::sign(
            signer,
            &blockhash,
            &signing::cancel_all(subaccount_id, symbol),
        );
        let request = self
            .http
            .post(format!("{}/order/cancel-all", self.url))
            .header("X-PUBKEY", signer.pubkey().to_string())
            .json(&json!({
                "subaccountId": subaccount_id,
                "symbol": symbol,
                "tradingAccount": account,
                "recentBlockhash": blockhash,
                "signature": format!("0:{signature}"),
            }));
        match self.send::<Value>("cancel-all", request).await {
            // The same action signed twice on one blockhash: the first stands.
            Err(error) if error.contains("DUPLICATE_SIGNATURE") => Ok(()),
            result => result.map(|_| ()),
        }
    }
}

/// The subaccount's cross-margin account, which every order names.
pub(super) fn cross_account(accounts: &[Account], subaccount_id: u8) -> Result<&Account, String> {
    accounts
        .iter()
        .find(|account| account.subaccount_id == subaccount_id && !account.isolated)
        .ok_or_else(|| {
            format!(
                "the wallet has no Gum trading account for subaccount {subaccount_id}; \
                 create and fund one first"
            )
        })
}

/// A warning if `history` was charged other fees than the ones configured,
/// which no fill event reports. Compares the latest fill of each role.
pub(super) fn fee_warning(history: &[HistoryOrder], fees: FeeBps) -> Option<String> {
    let number = |text: &Option<String>| text.as_deref()?.parse::<f64>().ok();
    let charged = |role: &str| {
        let fill = history
            .iter()
            .flat_map(|order| &order.transactions)
            .filter(|row| row.kind == "fill" && row.role.as_deref() == Some(role))
            .max_by_key(|row| row.timestamp)?;
        let value = number(&fill.price)? * number(&fill.size)?;
        Some(number(&fill.fee)? / value * 10_000.0).filter(|bps| bps.is_finite())
    };
    let differences: Vec<String> = [("maker", fees.maker_bps()), ("taker", fees.taker_bps())]
        .into_iter()
        .filter_map(|(role, configured)| {
            let bps = charged(role)?;
            ((bps - configured).abs() > 0.05).then(|| {
                format!(
                    "the last {role} fill paid {bps:.2} bps, but {role}_fee_bps is {configured}"
                )
            })
        })
        .collect();
    (!differences.is_empty()).then(|| differences.join("; "))
}

/// What wallet telemetry and the starting position read.
#[derive(Clone, Debug)]
pub struct GumBalanceParams {
    pub rest_url: String,
    pub subaccount_id: u8,
    pub symbol: String,
    pub instrument: String,
}

fn wallet_balances(
    account: &Account,
    positions: &[Position],
    params: &GumBalanceParams,
) -> Result<Vec<WalletBalance>, String> {
    let collateral = account
        .data
        .as_ref()
        .ok_or("Gum trading account without balances")?
        .token_balance;
    // Exactly one cross-margin row can exist per market.
    let row = positions
        .iter()
        .find(|row| row.symbol == params.symbol && !row.isolated && row.size != "0");
    let position = match row.map(|row| (row.side.as_str(), row.size.as_str())) {
        None => "0".to_owned(),
        Some(("Bid", size)) => size.to_owned(),
        Some(("Ask", size)) => format!("-{size}"),
        Some((side, _)) => return Err(format!("Gum position with side {side:?}")),
    };
    let sign = if collateral < 0 { "-" } else { "" };
    let collateral = crate::units::decimal_text(u128::from(collateral.unsigned_abs()), 6);
    Ok(vec![
        WalletBalance {
            asset: "USDC".into(),
            amount: format!("{sign}{collateral}"),
            kind: "deposited collateral".into(),
        },
        WalletBalance {
            asset: params.instrument.clone(),
            amount: position,
            kind: "position".into(),
        },
    ])
}

pub(crate) fn read_wallet_balances(
    params: &GumBalanceParams,
    owner: &str,
) -> Result<Vec<WalletBalance>, EvmError> {
    let read = || -> Result<_, String> {
        let wallet: Pubkey = owner.parse().map_err(|error| format!("Gum: {error}"))?;
        let rest = Rest::new(&params.rest_url)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("cannot start the async runtime: {error}"))?;
        runtime.block_on(async {
            let accounts = rest.accounts(&wallet).await?;
            let account = cross_account(&accounts, params.subaccount_id)?;
            let positions = rest.positions(&account.pubkey).await?;
            wallet_balances(account, &positions, params)
        })
    };
    read().map_err(EvmError::new)
}

#[cfg(test)]
mod tests {
    use super::super::order_entry_tests::sol;
    use super::*;

    fn row(value: Value) -> Position {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn reads_only_the_cross_margin_position_in_one_market() {
        let units = Units::new(&sol()).unwrap();
        let rows = [
            row(json!({"symbol": "SOL", "side": "Ask", "size": "1.5"})),
            row(json!({"symbol": "BTC", "side": "Bid", "size": "2"})),
            row(json!({"symbol": "SOL", "side": "Bid", "size": "9", "isolated": true})),
        ];
        assert_eq!(position_lots(&rows, "SOL", &units), Ok(-150));
        assert_eq!(position_lots(&[], "SOL", &units), Ok(0));
        let odd = row(json!({"symbol": "SOL", "side": "Long", "size": "1"}));
        assert!(position_lots(&[odd], "SOL", &units).is_err());
    }

    #[test]
    fn wallet_balances_report_collateral_and_signed_position() {
        let accounts: Vec<Account> = serde_json::from_value(json!([
            {"pubkey": Pubkey([1; 32]), "subaccountId": 0, "isolated": true, "market": "SOL"},
            {"pubkey": Pubkey([2; 32]), "subaccountId": 0, "isolated": false, "market": null,
             "data": {"tokenBalance": 1_250_500_000}},
        ]))
        .unwrap();
        let account = cross_account(&accounts, 0).unwrap();
        assert_eq!(account.pubkey, Pubkey([2; 32]));
        assert!(
            cross_account(&accounts, 1)
                .unwrap_err()
                .contains("subaccount 1")
        );

        let params = GumBalanceParams {
            rest_url: String::new(),
            subaccount_id: 0,
            symbol: "SOL".into(),
            instrument: "GUM.SOLUSDCP".into(),
        };
        let amounts = |positions: &[Position]| {
            wallet_balances(account, positions, &params)
                .unwrap()
                .into_iter()
                .map(|balance| (balance.asset, balance.amount))
                .collect::<Vec<_>>()
        };
        let expected = |position: &str| {
            vec![
                ("USDC".to_owned(), "1250.5".to_owned()),
                ("GUM.SOLUSDCP".to_owned(), position.to_owned()),
            ]
        };
        assert_eq!(amounts(&[]), expected("0"));
        let short = row(json!({"symbol": "SOL", "side": "Ask", "size": "1.5"}));
        assert_eq!(amounts(&[short]), expected("-1.5"));
    }

    #[test]
    fn warns_when_the_last_fills_paid_other_fees() {
        let history: Vec<HistoryOrder> = serde_json::from_value(json!([
            {"clientOrderId": "1", "originalSize": "2", "filledSize": "2", "status": "filled",
             "transactions": [
                {"signature": "a", "type": "submit", "timestamp": 10},
                // 0.5 bps of $200, then 2 bps: only the latest counts.
                {"signature": "b", "type": "fill", "timestamp": 11, "price": "100", "size": "1",
                 "fee": "0.005", "role": "maker"},
                {"signature": "c", "type": "fill", "timestamp": 12, "price": "100", "size": "1",
                 "fee": "0.02", "role": "maker"},
             ]},
        ]))
        .unwrap();
        let fees = |maker| FeeBps::new(maker, 3.5).unwrap();
        assert_eq!(fee_warning(&history, fees(2.0)), None);
        let warning = fee_warning(&history, fees(0.5)).unwrap();
        assert!(
            warning.contains("2.00 bps") && !warning.contains("taker"),
            "{warning}"
        );
        assert_eq!(fee_warning(&[], fees(0.5)), None);
    }

    #[test]
    fn client_order_ids_are_text_a_number_or_absent() {
        #[derive(Deserialize)]
        struct Row {
            #[serde(default, deserialize_with = "client_order_id")]
            id: Option<u64>,
        }
        for (text, expected) in [
            (r#"{"id":"18446744073709551615"}"#, Some(u64::MAX)),
            (r#"{"id":42}"#, Some(42)),
            (r#"{"id":"0"}"#, None),
            (r#"{"id":null}"#, None),
            ("{}", None),
        ] {
            assert_eq!(serde_json::from_str::<Row>(text).unwrap().id, expected);
        }
        assert!(serde_json::from_str::<Row>(r#"{"id":"abc"}"#).is_err());
    }
}

use crate::phoenix::validate_url;
use crate::validation::{
    ValidationError, validate_env_names, validate_nonzero_options, validate_order_caps,
    validate_positive_option, validate_venue_instrument,
};
use monte_core::InstrumentId;
use monte_core::fees::{MAX_FEE_BPS, valid_fee_bps};
use serde::Deserialize;

/// Gum's cross-margin subaccounts are numbered from 0 to 199.
const MAX_SUBACCOUNT_ID: u8 = 199;

/// A Gum perpetual, traded over Gum's WebSocket with orders the strategy's
/// Jupnet wallet signs. The market's units come from Gum at startup.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GumVenueConfig {
    /// `GUM.<SYMBOL>USDCP`, e.g. `GUM.SOLUSDCP`.
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must land on the market's grid.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// The cross-margin subaccount to trade, which must exist already.
    #[serde(default)]
    pub subaccount_id: u8,
    /// Gum's HTTP API (defaults to `https://api.gum.ag/perps`).
    #[serde(default)]
    pub rest_url: Option<String>,
    /// Gum's WebSocket (defaults to `wss://api.gum.ag/perps/ws`).
    #[serde(default)]
    pub websocket_url: Option<String>,
    /// Fees in bps of notional (2 is 0.02%). Gum's fill events do not report
    /// a fee, so each fill is charged these; a side left out takes the
    /// default (`monte_venues::fees::default_fee_bps`).
    #[serde(default)]
    pub maker_fee_bps: Option<f64>,
    #[serde(default)]
    pub taker_fee_bps: Option<f64>,
    /// The chain removes a resting order this long after it is placed, in
    /// whole seconds. Gum has no dead man's switch, so this is what clears
    /// the book if the strategy's machine dies. Unset, orders rest until
    /// canceled.
    #[serde(default)]
    pub order_ttl_ms: Option<u64>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the wallet's secret key, in base58 or as
    /// a JSON byte array; defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

pub(crate) fn validate_gum_venue(venue: &GumVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "GUM.", "Gum", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    if venue.subaccount_id > MAX_SUBACCOUNT_ID {
        errors.push(ValidationError::new(
            "venue.subaccount_id",
            format!("must be at most {MAX_SUBACCOUNT_ID}"),
        ));
    }
    for (url, path, schemes) in [
        (
            &venue.rest_url,
            "venue.rest_url",
            &["http://", "https://"][..],
        ),
        (
            &venue.websocket_url,
            "venue.websocket_url",
            &["ws://", "wss://"][..],
        ),
    ] {
        validate_url(url.as_deref(), path, schemes, false, errors);
    }
    for (value, path) in [
        (venue.maker_fee_bps, "venue.maker_fee_bps"),
        (venue.taker_fee_bps, "venue.taker_fee_bps"),
    ] {
        if value.is_some_and(|bps| !valid_fee_bps(bps)) {
            errors.push(ValidationError::new(
                path,
                format!("must be in bps, below {MAX_FEE_BPS} in magnitude (2 is 0.02%)"),
            ));
        }
    }
    if let Some(ttl) = venue.order_ttl_ms
        && (ttl == 0 || ttl % 1_000 != 0 || ttl / 1_000 > u64::from(u32::MAX))
    {
        errors.push(ValidationError::new(
            "venue.order_ttl_ms",
            "must be a whole number of seconds, e.g. 60000",
        ));
    }
    validate_nonzero_options(
        &[(venue.shutdown_grace_secs, "venue.shutdown_grace_secs")],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
    validate_env_names(
        &[(venue.private_key_env.as_deref(), "venue.private_key_env")],
        errors,
    );
}

#[cfg(test)]
mod tests {
    use crate::{KeyUse, VenueConfig};
    use serde_json::{Value, json};

    fn venue(fields: Value) -> VenueConfig {
        let mut venue = json!({
            "type": "Gum", "instrument": "GUM.SOLUSDCP", "tick_size": 0.001,
        });
        for (key, value) in fields.as_object().unwrap() {
            venue[key] = value.clone();
        }
        serde_json::from_value(venue).unwrap()
    }

    fn errors(config: &VenueConfig) -> Vec<String> {
        let mut errors = Vec::new();
        crate::validation::validate_venue(config, &mut errors);
        errors.into_iter().map(|error| error.to_string()).collect()
    }

    #[test]
    fn a_minimal_venue_validates_and_defaults() {
        let config = venue(json!({}));
        assert_eq!(errors(&config), Vec::<String>::new());
        assert_eq!(config.as_gum().unwrap().subaccount_id, 0);
        assert_eq!(config.venue_type(), "Gum");
        assert_eq!(config.private_key_env(), "STRATEGY_PRIVATE_KEY");
        // Startup refuses an account that rests orders in another market.
        assert_eq!(config.key_use(), KeyUse::Unshared);

        let full = venue(json!({
            "subaccount_id": 199, "rest_url": "http://localhost:1", "websocket_url": "ws://a/ws",
            "maker_fee_bps": -0.5, "taker_fee_bps": 3.5, "order_ttl_ms": 60_000,
            "shutdown_grace_secs": 5, "max_order_quantity": 10,
            "max_order_quote_notional": 1_000, "private_key_env": "GUM_KEY",
        }));
        assert_eq!(errors(&full), Vec::<String>::new());
        assert_eq!(full.private_key_env(), "GUM_KEY");
    }

    #[test]
    fn refuses_bad_fields() {
        for (field, value) in [
            ("instrument", json!("PHOENIX.SOLUSDCP")),
            ("tick_size", json!(0)),
            ("subaccount_id", json!(200)),
            ("rest_url", json!("api.gum.ag")),
            ("websocket_url", json!("https://api.gum.ag/perps/ws")),
            ("maker_fee_bps", json!(50_000)),
            ("taker_fee_bps", json!(50_000)),
            ("order_ttl_ms", json!(0)),
            ("order_ttl_ms", json!(1_500)),
            ("shutdown_grace_secs", json!(0)),
            ("max_order_quantity", json!(0)),
            ("private_key_env", json!("")),
        ] {
            let errors = errors(&venue(json!({ field: value })));
            assert_eq!(errors.len(), 1, "{field} {value}: {errors:?}");
            assert!(errors[0].contains(&format!("venue.{field}")), "{errors:?}");
        }
    }
}

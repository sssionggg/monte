//! Assembling the Gum live venue from runtime config and the environment.
//!
//! The market's units and minimums come from Gum's public API; the config
//! names the instrument, its tick and the subaccount. The only secret is the
//! wallet's key in `private_key_env` (default `STRATEGY_PRIVATE_KEY`). Gum's
//! wallets are Jupnet's, which have the same keys and addresses as Solana's.

use crate::RuntimeBuildError;
use crate::order_rules::gum_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{GumVenueConfig, VenueConfig};
use monte_core::InstrumentId;
use monte_execution::FeeBps;
use monte_strategy::OrderSizeRules;
use monte_venues::fees::default_fee_bps;
use monte_venues::gum::{self, GumBalanceParams, GumLiveConfig, connect_gum_live_venue};
use monte_venues::solana::SolanaSigner;
use std::time::Duration;

fn gum_venue_config(venue: &VenueConfig) -> Result<&GumVenueConfig, RuntimeBuildError> {
    venue
        .as_gum()
        .ok_or_else(|| RuntimeBuildError::UnsupportedVenue(venue.venue_type().to_owned()))
}

pub fn gum_shutdown_grace(venue: &GumVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

fn rest_url(venue: &GumVenueConfig) -> &str {
    venue.rest_url.as_deref().unwrap_or(gum::REST)
}

fn gum_signer(venue_config: &VenueConfig) -> Result<SolanaSigner, String> {
    crate::phoenix::signer_from_env("Gum", venue_config.private_key_env())
}

/// The wallet's address, which owns the trading accounts.
pub fn gum_wallet(venue_config: &VenueConfig) -> Result<String, String> {
    gum_signer(venue_config).map(|signer| signer.pubkey().to_string())
}

/// What wallet telemetry and the starting position read.
pub fn gum_balance_params(venue: &GumVenueConfig) -> Result<GumBalanceParams, String> {
    let instrument = venue
        .instrument
        .as_ref()
        .ok_or("venue.instrument is missing")?;
    let rest_url = rest_url(venue);
    let definition = gum::definition_blocking(rest_url, instrument.as_str())?;
    Ok(GumBalanceParams {
        rest_url: rest_url.to_owned(),
        subaccount_id: venue.subaccount_id,
        symbol: definition.symbol,
        instrument: definition.instrument,
    })
}

/// The venue's fees, each side from config if it sets it, else the default.
fn gum_fees(
    venue: &GumVenueConfig,
    instrument: &InstrumentId,
) -> Result<FeeBps, RuntimeBuildError> {
    let default = default_fee_bps(instrument.as_str())
        .ok_or_else(|| venue_error(format!("{instrument} has no default fees")))?;
    FeeBps::new(
        venue.maker_fee_bps.unwrap_or(default.maker_bps()),
        venue.taker_fee_bps.unwrap_or(default.taker_bps()),
    )
    .map_err(venue_error)
}

/// Connect to Gum and start the order-entry worker. Startup cancels what the
/// subaccount already rests in the market; it places no order.
pub fn build_gum_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = gum_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let fees = gum_fees(venue, &instrument)?;
    let signer = gum_signer(venue_config).map_err(venue_error)?;
    crate::wallet_lock::claim_solana_wallet(&signer.pubkey().to_string())?;

    let rest_url = rest_url(venue).to_owned();
    let definition =
        gum::definition_blocking(&rest_url, instrument.as_str()).map_err(venue_error)?;
    let order_rules = gum_order_rules(&definition).map_err(venue_error)?;
    let live = connect_gum_live_venue(GumLiveConfig {
        instrument,
        definition,
        tick_size,
        rest_url,
        websocket_url: venue
            .websocket_url
            .clone()
            .unwrap_or_else(|| gum::WEBSOCKET.to_owned()),
        signer,
        subaccount_id: venue.subaccount_id,
        fees,
        // Validation keeps it a whole number of seconds that fits.
        order_ttl: venue.order_ttl_ms.map(|ms| (ms / 1_000) as u32),
    })
    .map_err(|error| venue_error(error.to_string()))?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Gum: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_fee_is_the_configured_one_or_the_default() {
        let fees = |fields: &str| {
            let json = format!(r#"{{"type": "Gum", "instrument": "GUM.SOLUSDCP"{fields}}}"#);
            let config: VenueConfig = serde_json::from_str(&json).unwrap();
            let venue = config.as_gum().unwrap();
            let fees = gum_fees(venue, venue.instrument.as_ref().unwrap()).unwrap();
            (fees.maker_bps(), fees.taker_bps())
        };
        assert_eq!(fees(""), (0.5, 3.5));
        assert_eq!(fees(r#", "maker_fee_bps": -0.2"#), (-0.2, 3.5));
        assert_eq!(fees(r#", "taker_fee_bps": 2"#), (0.5, 2.0));
    }
}

//! The strategy's prices and sizes in the whole lots a Gum order signs.

use super::{MarketDefinition, QUOTE_NATIVE};
use crate::units::DecimalStep;
use monte_execution::RejectReason;

#[derive(Clone, Debug)]
pub(super) struct Units {
    price: DecimalStep,
    quantity: DecimalStep,
    min_quantity: f64,
    min_notional: f64,
    /// What the API multiplies a JSON price by, rounds, then divides by to
    /// get lots, and what it multiplies a JSON quantity by.
    price_multiplier: f64,
    price_divisor: u64,
    quantity_multiplier: f64,
}

impl Units {
    pub(super) fn new(definition: &MarketDefinition) -> Result<Self, String> {
        let number = |label: &str, text: &str| {
            text.parse::<f64>()
                .ok()
                .filter(|value| value.is_finite() && *value >= 0.0)
                .ok_or_else(|| format!("invalid Gum {label} {text:?}"))
        };
        let base = 10u64
            .checked_pow(definition.base_decimals)
            .filter(|_| definition.base_lot_size > 0 && definition.quote_lot_size > 0)
            .ok_or("invalid Gum lot sizes")?;
        Ok(Self {
            price: DecimalStep::parse(&definition.tick_size, "Gum", "tick_size")?,
            quantity: DecimalStep::parse(&definition.quantity_step, "Gum", "quantity_step")?,
            min_quantity: number("min_quantity", &definition.min_quantity)?,
            min_notional: number("min_notional", &definition.min_notional)?,
            price_multiplier: QUOTE_NATIVE * definition.base_lot_size as f64,
            price_divisor: base
                .checked_mul(definition.quote_lot_size)
                .ok_or("Gum lot sizes overflow")?,
            quantity_multiplier: (base / definition.base_lot_size) as f64,
        })
    }

    /// The strategy's tick must be a whole number of the market's.
    pub(super) fn check_tick_size(&self, tick_size: f64) -> Result<(), String> {
        self.price
            .positive_steps(tick_size, "configured tick_size")
            .map(|_| ())
    }

    /// Lots for an order, refusing one Gum would reject or read differently.
    pub(super) fn order_lots(&self, price: f64, quantity: f64) -> Result<(u64, u64), RejectReason> {
        let price_lots = self
            .price
            .positive_steps(price, "price")
            .map_err(RejectReason::InvalidPrice)?;
        let base_lots = self
            .quantity
            .positive_steps(quantity, "quantity")
            .map_err(RejectReason::InvalidSize)?;
        if quantity + 1e-12 < self.min_quantity {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} is below Gum's minimum {}",
                self.min_quantity
            )));
        }
        let notional = price * quantity;
        if notional + 1e-9 < self.min_notional {
            return Err(RejectReason::BelowMinimumValue(format!(
                "order value {notional:.6} is below Gum's minimum {}",
                self.min_notional
            )));
        }
        // The API derives the lots again from the JSON numbers and checks the
        // signature against its own answer. Its division truncates, so a
        // market whose rounding differs must be refused here, by name.
        let theirs = (price * self.price_multiplier).round() as u64 / self.price_divisor;
        if theirs != price_lots {
            return Err(RejectReason::InvalidPrice(format!(
                "Gum would read price {price} as {theirs} ticks, not {price_lots}"
            )));
        }
        let theirs = (quantity * self.quantity_multiplier).round() as u64;
        if theirs != base_lots {
            return Err(RejectReason::InvalidSize(format!(
                "Gum would read quantity {quantity} as {theirs} lots, not {base_lots}"
            )));
        }
        Ok((price_lots, base_lots))
    }

    pub(super) fn price_text(&self, lots: u64) -> String {
        self.price.format_units(lots)
    }

    pub(super) fn quantity_text(&self, lots: u64) -> String {
        self.quantity.format_units(lots)
    }

    /// The decimal nearest to a whole number of ticks. Multiplying by the
    /// tick would give 87.23000000000001 for 87.23.
    pub(super) fn price(&self, lots: u64) -> f64 {
        self.price_text(lots).parse().expect("plain decimal")
    }

    pub(super) fn quantity(&self, lots: u64) -> f64 {
        self.quantity_text(lots).parse().expect("plain decimal")
    }

    pub(super) fn position_text(&self, lots: i128) -> String {
        self.quantity.format_signed_units(lots)
    }

    /// A decimal quantity the API reports, in lots.
    pub(super) fn parse_quantity(&self, text: &str) -> Result<u64, String> {
        self.quantity.parse_units(text)
    }
}

#[cfg(test)]
mod tests {
    use super::super::order_entry_tests::sol;
    use super::*;

    #[test]
    fn converts_orders_and_refuses_what_gum_would() {
        let units = Units::new(&sol()).unwrap();
        assert_eq!(units.order_lots(100.251, 1.5), Ok((100_251, 150)));
        assert_eq!(units.price(100_251), 100.251);
        assert_eq!(units.quantity(150), 1.5);
        assert!(matches!(
            units.order_lots(100.2505, 1.5),
            Err(RejectReason::InvalidPrice(_))
        ));
        for quantity in [0.0, 0.001, 1.505] {
            assert!(matches!(
                units.order_lots(100.0, quantity),
                Err(RejectReason::InvalidSize(_))
            ));
        }
        // 0.05 SOL at 99.99 is worth just under $5.
        assert!(matches!(
            units.order_lots(99.99, 0.05),
            Err(RejectReason::BelowMinimumValue(_))
        ));
        assert_eq!(units.order_lots(100.0, 0.05), Ok((100_000, 5)));
    }

    /// Every tick a market can quote must survive the API's own rounding.
    #[test]
    fn api_rounding_agrees_on_every_listed_grid() {
        // (tick, step, base lot, quote lot) of BTC, ETH, SOL and JUP.
        for (tick, step, base_lot, quote_lot) in [
            ("1", "0.0001", 100, 100),
            ("0.01", "0.001", 1_000, 10),
            ("0.001", "0.01", 10_000, 10),
            ("0.00001", "0.1", 100_000, 1),
        ] {
            let units = Units::new(&MarketDefinition {
                tick_size: tick.into(),
                quantity_step: step.into(),
                min_quantity: step.into(),
                min_notional: "0".into(),
                base_lot_size: base_lot,
                quote_lot_size: quote_lot,
                ..sol()
            })
            .unwrap();
            for lots in (1..2_000).chain(87_000..89_000) {
                assert_eq!(
                    units.order_lots(units.price(lots), units.quantity(lots)),
                    Ok((lots, lots)),
                    "{tick} {step}"
                );
            }
        }
    }

    #[test]
    fn a_price_the_api_would_truncate_is_refused() {
        // Nine base decimals and these lots are the SDK's test market: its
        // tick of 0.1 cannot carry 100.25, which it silently reads as 100.2.
        let coarse = MarketDefinition {
            tick_size: "0.05".into(),
            base_decimals: 9,
            base_lot_size: 1_000_000,
            quote_lot_size: 100,
            quantity_step: "0.001".into(),
            ..sol()
        };
        let error = Units::new(&coarse).unwrap().order_lots(100.25, 1.5);
        assert!(
            matches!(error, Err(RejectReason::InvalidPrice(_))),
            "{error:?}"
        );
    }

    #[test]
    fn a_strategy_tick_may_span_several_market_ticks() {
        let units = Units::new(&sol()).unwrap();
        units.check_tick_size(0.001).unwrap();
        units.check_tick_size(0.05).unwrap();
        assert!(units.check_tick_size(0.0005).is_err());
        assert!(units.check_tick_size(0.0).is_err());
    }
}

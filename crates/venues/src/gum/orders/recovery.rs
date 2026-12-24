//! Settling Gum orders after a lost connection. Gum does not redeliver the
//! events we missed, so the open orders, the order history and the position
//! take their place. The shared ledger decides when the evidence is complete.

use super::*;
use crate::gum::rest::{HistoryOrder, OpenOrder};
use crate::recovery::{Reply, Snapshot, Status, driver::RecoveryDriver};
use std::collections::BTreeSet;

/// How far a machine's clock may be off the chain's when asking for the orders
/// created around the time one was sent.
const CLOCK_MARGIN_SECS: u64 = 10;

/// What the sockets delivered while no session was trading.
pub(in crate::gum) enum Evidence {
    Event(Box<AccountEvent>),
    Refused(Request, String),
}

pub(in crate::gum) struct Recovery {
    pub(in crate::gum) episode: RecoveryDriver,
    /// Fills handed to the ledger, by trade ID, until it releases them.
    executions: HashMap<String, Execution>,
    accepted_at: HashMap<InternalOrderId, Stamp>,
    rejections: HashMap<InternalOrderId, (RejectReason, Stamp)>,
    /// Orders the fills given to the ledger, which breaks ties by trade ID.
    sequence: u64,
}

impl Recovery {
    /// Start settling once a new connection is up.
    pub(in crate::gum) fn start(
        orders: &GumOrders,
        deadline: Instant,
    ) -> Result<Self, ExecutionError> {
        let seeds = orders.open.values().map(|order| order.core.clone());
        let mut episode =
            RecoveryDriver::keep(VENUE, orders.position, seeds.collect(), deadline, false)?;
        episode.reply(Reply::Connected)?;
        Ok(Self {
            episode,
            executions: HashMap::new(),
            accepted_at: HashMap::new(),
            rejections: HashMap::new(),
            sequence: 0,
        })
    }

    fn remember(&mut self, snapshot: &mut Snapshot, order: &Tracked, execution: Execution) {
        let second = execution.at.timestamp() / 1_000_000_000;
        self.sequence += 1;
        snapshot
            .trade_order
            .insert(execution.id.clone(), second * 1_000_000 + self.sequence);
        snapshot.fills.push(Fill {
            order: order.core.id.clone(),
            venue: order.venue_order_id(),
            trade: execution.id.clone(),
            quantity: execution.lots,
        });
        self.accepted_at
            .entry(order.core.id.clone())
            .or_insert(execution.at);
        self.executions.insert(execution.id.clone(), execution);
    }

    fn event(
        &mut self,
        orders: &mut GumOrders,
        snapshot: &mut Snapshot,
        event: &AccountEvent,
        now: Timestamp,
    ) -> Result<(), ExecutionError> {
        let at = event.stamp(now);
        match event.action.as_str() {
            "Submit" if orders.in_market(event) => {
                if let Some(id) = orders.accepted(event)? {
                    let order = &orders.open[&id];
                    let id = order.core.id.clone();
                    self.accepted_at.insert(id.clone(), at);
                    snapshot
                        .orders
                        .push((id, Status::Accepted(order.venue_order_id())));
                }
            }
            "Fill" if orders.in_market(event) => {
                if let Some((id, execution)) = orders.filled(event, now)? {
                    self.remember(snapshot, &orders.open[&id], execution);
                }
            }
            "Cancel" => {
                if let Some(order) = orders.open_order(event) {
                    let total = GumOrders::total_filled(order, event)?;
                    order.closed_at.get_or_insert(at);
                    snapshot.orders.push((
                        order.core.id.clone(),
                        Status::Closed(order.venue_order_id(), Some(total)),
                    ));
                }
            }
            "Error" => {
                let error = event.error.as_deref().unwrap_or("no reason given");
                if let Some(order) = orders
                    .open_order(event)
                    .filter(|order| order.unanswered() && !not_found(error))
                {
                    let id = order.core.id.clone();
                    self.reject(snapshot, id, reject_reason(error), at);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn reject(
        &mut self,
        snapshot: &mut Snapshot,
        id: InternalOrderId,
        reason: RejectReason,
        at: Stamp,
    ) {
        snapshot.orders.push((id.clone(), Status::Rejected));
        self.rejections.entry(id).or_insert((reason, at));
    }

    /// Our open orders that history has to explain: those that left the book,
    /// never reached it, or filled further than we know.
    pub(in crate::gum) fn unexplained(
        &self,
        orders: &GumOrders,
        resting: &[OpenOrder],
    ) -> Result<BTreeSet<u64>, ExecutionError> {
        let mut unexplained: BTreeSet<u64> = orders.open.keys().copied().collect();
        for row in resting.iter().filter(|row| row.symbol == orders.symbol) {
            let Some(id) = row.client_order_id else {
                continue;
            };
            if let Some(order) = orders.open.get(&id)
                && orders.filled_lots(order, row)? == order.core.fills.executed()
            {
                unexplained.remove(&id);
            }
        }
        Ok(unexplained)
    }

    /// The chain seconds, first and last, in which the orders in `wanted` can
    /// have landed. An order can rest for hours, so reading everything since
    /// the oldest one could take longer than recovery has.
    pub(in crate::gum) fn history_windows(
        orders: &GumOrders,
        wanted: &BTreeSet<u64>,
    ) -> Vec<(u64, u64)> {
        let landing = orders.patience.landing.as_secs();
        let mut windows: Vec<(u64, u64)> = Vec::new();
        for sent in wanted {
            let sent = sent / 1_000_000_000;
            let start = sent.saturating_sub(CLOCK_MARGIN_SECS);
            let end = sent + landing + CLOCK_MARGIN_SECS;
            match windows.last_mut() {
                Some(last) if start <= last.1 => last.1 = end,
                _ => windows.push((start, end)),
            }
        }
        windows
    }

    /// Give the ledger one complete reading. `began` is when it started: an
    /// order that could no longer land by then, and that neither the book nor
    /// history shows, never will.
    pub(in crate::gum) fn reconcile(
        &mut self,
        orders: &mut GumOrders,
        began: Instant,
        resting: &[OpenOrder],
        history: &[HistoryOrder],
        evidence: impl IntoIterator<Item = Evidence>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut snapshot = Snapshot {
            history_complete: true,
            ..Snapshot::default()
        };
        let mut traced = BTreeSet::new();
        for evidence in evidence {
            match evidence {
                Evidence::Event(event) => {
                    traced.extend(event.client_order_id);
                    self.event(orders, &mut snapshot, &event, now)?;
                }
                Evidence::Refused(Request::Place(id), error) if !is_duplicate(&error) => {
                    if let Some(order) = orders.open.get(&id).filter(|order| order.unanswered()) {
                        traced.insert(id);
                        let id = order.core.id.clone();
                        self.reject(&mut snapshot, id, reject_reason(&error), Stamp::Local(now));
                    }
                }
                Evidence::Refused(..) => {}
            }
        }
        for row in history {
            if let Some(id) = row
                .client_order_id
                .filter(|id| orders.open.contains_key(id))
            {
                traced.insert(id);
                self.history(orders, &mut snapshot, id, row, now)?;
            }
        }
        snapshot.book_empty = self.book(orders, &mut snapshot, resting, &mut traced)?;
        for (id, order) in &orders.open {
            if order.unanswered() && !traced.contains(id) && order.lapses < began {
                let reason = format!("{VENUE} never placed the order before the connection failed");
                self.reject(
                    &mut snapshot,
                    order.core.id.clone(),
                    RejectReason::Reconnecting(reason),
                    Stamp::Local(now),
                );
            }
        }
        let actions = self.episode.reply(Reply::Orders(snapshot))?;
        self.publish(orders, actions, now)
    }

    /// Read the resting orders. Returns whether our side of the book is
    /// empty, or `None` when the reading is older than what we know.
    fn book(
        &mut self,
        orders: &GumOrders,
        snapshot: &mut Snapshot,
        resting: &[OpenOrder],
        traced: &mut BTreeSet<u64>,
    ) -> Result<Option<bool>, ExecutionError> {
        let mut empty = Some(true);
        for row in resting.iter().filter(|row| row.symbol == orders.symbol) {
            let id = row.client_order_id.filter(|id| {
                orders.open.contains_key(id) || orders.closed.contains_key(id) || orders.forgot(*id)
            });
            let Some(id) = id.filter(|_| !row.isolated) else {
                return Err(ExecutionError::new(format!(
                    "Gum rests order {}, which this strategy did not place",
                    row.order_id
                )));
            };
            let Some(order) = orders.open.get(&id) else {
                empty = None;
                continue;
            };
            traced.insert(id);
            let id = order.core.id.clone();
            let filled = orders.filled_lots(order, row)?;
            snapshot.orders.push((id.clone(), Status::Reported(filled)));
            snapshot
                .orders
                .push((id, Status::Open(order.venue_order_id())));
            empty = empty.map(|_| false);
        }
        Ok(empty)
    }

    fn history(
        &mut self,
        orders: &mut GumOrders,
        snapshot: &mut Snapshot,
        id: u64,
        row: &HistoryOrder,
        now: Timestamp,
    ) -> Result<(), ExecutionError> {
        let lots = |text: &str| {
            orders
                .units
                .parse_quantity(text)
                .map_err(ExecutionError::new)
        };
        let (size, filled) = (lots(&row.original_size)?, lots(&row.filled_size)?);
        // The times are whole seconds, so rows with equal ones keep their order.
        let mut transactions: Vec<_> = row.transactions.iter().collect();
        transactions.sort_by_key(|transaction| transaction.timestamp);
        let at = |kind: &str| {
            let found = transactions.iter().rev().find(|row| row.kind == kind);
            Stamp::from_ms(found.map(|row| row.timestamp * 1_000), now)
        };
        let (submitted, canceled) = (at("submit"), at("cancel"));
        let mut fills: Vec<(&str, Stamp, bool, Vec<(u64, f64)>)> = Vec::new();
        for transaction in transactions.iter().filter(|row| row.kind == "fill") {
            let (Some(price), Some(size)) = (&transaction.price, &transaction.size) else {
                return Err(ExecutionError::new(
                    "Gum history fill without price or size",
                ));
            };
            let price = price
                .parse::<f64>()
                .ok()
                .filter(|price| price.is_finite() && *price > 0.0)
                .ok_or_else(|| ExecutionError::new(format!("Gum history fill at {price:?}")))?;
            let fill = (lots(size)?, price);
            let signature = transaction.signature.as_str();
            match fills.iter_mut().find(|(other, ..)| *other == signature) {
                Some((.., rows)) => rows.push(fill),
                None => fills.push((
                    signature,
                    Stamp::from_ms(Some(transaction.timestamp * 1_000), now),
                    transaction.role.as_deref() == Some("maker"),
                    vec![fill],
                )),
            }
        }

        let order = orders.open.get_mut(&id).expect("open order");
        if size != order.core.quantity {
            return Err(ExecutionError::new(format!(
                "Gum history has order {} at size {}, not the size it was placed with",
                order.core.id, row.original_size
            )));
        }
        let internal = order.core.id.clone();
        self.accepted_at
            .entry(internal.clone())
            .or_insert(submitted);
        for (signature, at, maker, rows) in fills {
            if let Some(execution) = order.recovered(signature, &rows, maker, at) {
                self.remember(snapshot, order, execution);
            }
        }
        let venue = order.venue_order_id();
        let status = match row.status.as_str() {
            "open" | "partially_filled" => {
                snapshot
                    .orders
                    .push((internal.clone(), Status::Reported(filled)));
                Status::Accepted(venue)
            }
            "filled" | "cancelled" | "partially_filled_cancelled" | "expired" => {
                order.closed_at.get_or_insert(canceled);
                Status::Closed(venue, Some(filled))
            }
            // Liquidation is not something a strategy can quote through.
            status => {
                return Err(ExecutionError::new(format!(
                    "Gum history reports order {internal} as {status}"
                )));
            }
        };
        snapshot.orders.push((internal, status));
        Ok(())
    }

    pub(in crate::gum) fn position(&mut self, lots: i128) -> Result<(), ExecutionError> {
        self.episode.reply(Reply::Position(lots)).map(|_| ())
    }

    /// Everything is settled: release the cancels that did not go through.
    pub(in crate::gum) fn drain(
        &mut self,
        orders: &mut GumOrders,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let actions = self.episode.reply(Reply::Drained)?;
        let events = self.publish(orders, actions, now)?;
        orders.waiting.clear();
        orders.reported_position = None;
        orders.position_off_since = None;
        orders.position_heard = None;
        for order in orders.open.values_mut() {
            order.cancel_waiting = false;
            order.due = None;
        }
        Ok(events)
    }

    fn publish(
        &mut self,
        orders: &mut GumOrders,
        actions: Vec<Action>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let GumOrders {
            open,
            client_order_ids,
            ..
        } = orders;
        let completing = self.episode.manager.commit_orders(&actions, |core| {
            if let Some(order) = client_order_ids
                .get(&core.id)
                .and_then(|id| open.get_mut(id))
            {
                order.core.clone_from(core);
            }
        });
        let tracked = |orders: &GumOrders, id: &InternalOrderId| {
            orders
                .client_order_ids
                .get(id)
                .copied()
                .ok_or_else(|| ExecutionError::new(format!("Gum recovery lost order {id}")))
        };
        let mut events = Vec::with_capacity(actions.len());
        for action in actions {
            events.push(match &action {
                Action::Filled(fill) => {
                    let id = tracked(orders, &fill.order)?;
                    let execution = self
                        .executions
                        .remove(&fill.trade)
                        .ok_or_else(|| ExecutionError::new("Gum recovery lost a fill"))?;
                    orders.publish_fill(id, &execution, completing.contains(&fill.trade))
                }
                Action::Rejected(id) => {
                    let (reason, at) = self
                        .rejections
                        .remove(id)
                        .ok_or_else(|| ExecutionError::new("Gum recovery lost a rejection"))?;
                    rejected(id, reason, at)
                }
                Action::Accepted(id, _) => {
                    let at = self.accepted_at.get(id).copied();
                    action.order_event(at.unwrap_or(Stamp::Local(now)), still_open)?
                }
                Action::Expired(id) | Action::Cancel(id, _) => {
                    let closed = orders.open[&tracked(orders, id)?].closed_at;
                    action.order_event(closed.unwrap_or(Stamp::Local(now)), still_open)?
                }
                other => {
                    return Err(ExecutionError::new(format!(
                        "unexpected Gum recovery action: {other:?}"
                    )));
                }
            });
        }
        let settled: Vec<u64> = orders
            .open
            .iter()
            .filter(|(_, order)| order.core.accounted())
            .map(|(id, _)| *id)
            .collect();
        for id in settled {
            orders.close(id);
        }
        Ok(events)
    }
}

impl GumOrders {
    /// How much of a resting order Gum says has filled.
    fn filled_lots(&self, order: &Tracked, row: &OpenOrder) -> Result<u64, ExecutionError> {
        let lots = |text: &str| self.units.parse_quantity(text).map_err(ExecutionError::new);
        let (size, left) = (lots(&row.initial_size)?, lots(&row.remaining_size)?);
        size.checked_sub(left)
            .filter(|_| size == order.core.quantity)
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "Gum rests order {} with {left} of {size} lots left, but it was placed with {}",
                    order.core.id, order.core.quantity
                ))
            })
    }
}

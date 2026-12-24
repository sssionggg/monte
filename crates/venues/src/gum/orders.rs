//! The orders one Gum session has placed, and what each message from Gum
//! means for them.
//!
//! Gum's reply to a request says only that it was queued. The chain decides:
//! a `Submit` or `Fill` event accepts an order, an `Error` event refuses it,
//! and a `Cancel` event says how much of it was never filled. The client
//! order ID, which we choose before sending, names the order throughout, so
//! it also serves as the venue order ID.

use super::rest;
use super::signing::Lifetime;
use super::units::Units;
use super::wire::{AccountEvent, NewOrder, Request};
use super::{MarketDefinition, VENUE};
use crate::recovery::{Action, Fill, Order, OrderState};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FeeBps, FillLiquidity, OrderEvent, RejectReason,
    SubmitOrderRequest,
};
use std::collections::{HashMap, VecDeque};
use std::time::Duration;
use tokio::time::Instant;

pub(super) mod recovery;

/// Closed orders kept to recognize a late or repeated event.
const REMEMBERED: usize = 2048;

/// How long the worker waits before it doubts what it has not heard.
#[derive(Clone, Copy, Debug)]
pub(super) struct Patience {
    /// From sending a request to its outcome on chain.
    pub answer: Duration,
    /// From signing a placement until it can no longer land. A blockhash
    /// stays valid for about 45 s.
    pub landing: Duration,
    /// How long the reported position may differ from our fills.
    pub position: Duration,
}

/// What one transaction has filled of one order. The stream names each fill;
/// order history lists them by transaction only, so a fill recovered from
/// there is matched to the stream's by quantity.
#[derive(Clone, Debug, Default)]
struct Transaction {
    streamed: Vec<(String, u64)>,
    published_lots: u64,
    /// Sum of price times lots.
    published_value: f64,
}

/// A new execution, from either source.
#[derive(Clone, Debug)]
pub(super) struct Execution {
    id: String,
    transaction: String,
    lots: u64,
    price: f64,
    maker: bool,
    at: Stamp,
}

#[derive(Clone, Debug)]
pub(super) struct Tracked {
    core: Order,
    client_order_id: u64,
    transactions: HashMap<String, Transaction>,
    /// A cancel was asked for but not sent: the placement is unanswered, or
    /// Gum's rate limit is in force.
    cancel_waiting: bool,
    /// When Gum's silence about this order becomes a reason to reconnect.
    due: Option<Instant>,
    /// When the placement can no longer land.
    lapses: Instant,
    closed_at: Option<Stamp>,
}

impl Tracked {
    fn venue_order_id(&self) -> monte_core::VenueOrderId {
        self.client_order_id.to_string().into()
    }

    fn unanswered(&self) -> bool {
        matches!(self.core.state, OrderState::Uncertain)
    }

    /// Record a fill from the stream. `None` if it was already counted.
    fn streamed(&mut self, event: &AccountEvent, execution: Execution) -> Option<Execution> {
        let transaction = self
            .transactions
            .entry(event.signature.clone())
            .or_default();
        if transaction
            .streamed
            .iter()
            .any(|(id, _)| *id == execution.id)
        {
            return None;
        }
        transaction
            .streamed
            .push((execution.id.clone(), execution.lots));
        let total: u64 = transaction.streamed.iter().map(|(_, lots)| lots).sum();
        // Order history may already have supplied some of this transaction.
        let lots = total.saturating_sub(transaction.published_lots);
        if lots == 0 {
            return None;
        }
        transaction.published_lots += lots;
        transaction.published_value += execution.price * lots as f64;
        Some(Execution { lots, ..execution })
    }

    /// Record what order history says one transaction filled in all, as
    /// `(lots, price)` rows. `None` if the stream already gave all of it.
    fn recovered(
        &mut self,
        signature: &str,
        rows: &[(u64, f64)],
        maker: bool,
        at: Stamp,
    ) -> Option<Execution> {
        let transaction = self.transactions.entry(signature.to_owned()).or_default();
        let total: u64 = rows.iter().map(|(lots, _)| lots).sum();
        let lots = total.checked_sub(transaction.published_lots)?;
        if lots == 0 {
            return None;
        }
        // The average price of what is missing, which rounding must not push
        // outside the prices that traded.
        let value: f64 = rows.iter().map(|(lots, price)| *lots as f64 * price).sum();
        let prices = rows.iter().map(|(_, price)| *price);
        let price = ((value - transaction.published_value) / lots as f64)
            .max(prices.clone().fold(f64::INFINITY, f64::min))
            .min(prices.fold(f64::NEG_INFINITY, f64::max));
        // One transaction can fill several of our orders.
        let id = format!(
            "{signature}:{}:history:{}",
            self.client_order_id, transaction.published_lots
        );
        transaction.published_lots = total;
        transaction.published_value += price * lots as f64;
        Some(Execution {
            id,
            transaction: signature.to_owned(),
            lots,
            price,
            maker,
            at,
        })
    }
}

/// Whose order an event concerns.
enum Owner {
    Open(u64),
    Closed(u64),
    /// From before this session, or too long ago to remember. The position
    /// we started from, or have reconciled since, already includes it.
    Past,
}

/// What a message implies.
#[derive(Debug, Default)]
pub(super) struct Reaction {
    pub events: Vec<VenueEvent>,
    /// Gum's rate limit refused the request.
    pub throttled: bool,
}

pub(super) struct GumOrders {
    instrument: InstrumentId,
    symbol: String,
    market_address: String,
    /// Our trading account, as events name it.
    account: String,
    units: Units,
    fees: FeeBps,
    /// How long a resting order lives; `None` until canceled.
    order_ttl: Option<u32>,
    patience: Patience,
    /// Chain second this session started in.
    started_secs: u64,
    first_client_order_id: u64,
    next_client_order_id: u64,
    /// Signed base lots, from startup and every fill since.
    position: i128,
    /// What Gum last pushed as the position, and since when our fills have
    /// not added up to it.
    reported_position: Option<i128>,
    position_off_since: Option<Instant>,
    /// When Gum last pushed our open position, which it repeats every 2 s.
    position_heard: Option<Instant>,
    open: HashMap<u64, Tracked>,
    client_order_ids: HashMap<InternalOrderId, u64>,
    /// Cancels waiting to be sent, oldest first.
    waiting: VecDeque<u64>,
    closed: HashMap<u64, Tracked>,
    closed_order: VecDeque<u64>,
    /// The newest closed order no longer remembered.
    forgotten: Option<u64>,
}

pub(super) struct Setup {
    pub instrument: InstrumentId,
    pub account: String,
    pub units: Units,
    pub fees: FeeBps,
    pub order_ttl: Option<u32>,
    pub patience: Patience,
    pub position: i128,
    pub now: Timestamp,
}

impl GumOrders {
    pub(super) fn new(definition: &MarketDefinition, setup: Setup) -> Self {
        let first = setup.now;
        Self {
            symbol: definition.symbol.clone(),
            market_address: definition.market_address.clone(),
            instrument: setup.instrument,
            account: setup.account,
            units: setup.units,
            fees: setup.fees,
            order_ttl: setup.order_ttl,
            patience: setup.patience,
            started_secs: first / 1_000_000_000,
            first_client_order_id: first,
            next_client_order_id: first,
            position: setup.position,
            reported_position: None,
            position_off_since: None,
            position_heard: None,
            open: HashMap::new(),
            client_order_ids: HashMap::new(),
            waiting: VecDeque::new(),
            closed: HashMap::new(),
            closed_order: VecDeque::new(),
            forgotten: None,
        }
    }

    pub(super) fn symbol(&self) -> &str {
        &self.symbol
    }

    pub(super) fn units(&self) -> &Units {
        &self.units
    }

    /// Whether anything may still rest on the book.
    pub(super) fn any_open(&self) -> bool {
        !self.open.is_empty()
    }

    /// When the last placement still without an answer can no longer land.
    pub(super) fn unanswered_until(&self) -> Option<Instant> {
        self.open
            .values()
            .filter(|order| order.unanswered())
            .map(|order| order.lapses)
            .max()
    }

    /// Check `request` and register the order. Call right before sending.
    pub(super) fn submit(
        &mut self,
        request: &SubmitOrderRequest,
        now_ts: Timestamp,
        now: Instant,
    ) -> Result<NewOrder, RejectReason> {
        let invalid = |reason: String| Err(RejectReason::InvalidOrder(reason));
        if request.instrument != self.instrument {
            return invalid(format!(
                "Gum venue trades {}, not {}",
                self.instrument, request.instrument
            ));
        }
        if self
            .client_order_ids
            .contains_key(&request.internal_order_id)
        {
            return invalid(format!(
                "duplicate internal order ID {}",
                request.internal_order_id
            ));
        }
        let lifetime = match (request.order_type, request.time_in_force) {
            (OrderType::Limit, TimeInForce::Gtc) => self
                .order_ttl
                .map_or(Lifetime::GoodTilCanceled, Lifetime::Seconds),
            (_, TimeInForce::Ioc) | (OrderType::Ioc, _) => Lifetime::ImmediateOrCancel,
        };
        let ioc = lifetime == Lifetime::ImmediateOrCancel;
        if request.post_only && ioc {
            return invalid("Gum post-only orders cannot be immediate-or-cancel".into());
        }
        let (price_lots, base_lots) = self.units.order_lots(request.price, request.quantity)?;
        // The time in nanoseconds: unique across restarts, and it tells
        // recovery how far back to look for the order.
        let client_order_id = self.next_client_order_id.max(now_ts);
        self.next_client_order_id = client_order_id + 1;
        self.client_order_ids
            .insert(request.internal_order_id.clone(), client_order_id);
        self.open.insert(
            client_order_id,
            Tracked {
                core: Order::submitted_lots(
                    request.internal_order_id.clone(),
                    request.side,
                    base_lots,
                    ioc,
                ),
                client_order_id,
                transactions: HashMap::new(),
                cancel_waiting: false,
                due: Some(now + self.patience.answer),
                lapses: now + self.patience.landing,
                closed_at: None,
            },
        );
        Ok(NewOrder {
            client_order_id,
            side: request.side,
            post_only: request.post_only,
            lifetime,
            price_lots,
            base_lots,
            price_text: self.units.price_text(price_lots),
            quantity_text: self.units.quantity_text(base_lots),
        })
    }

    /// Queue a cancel for [`Self::next_cancel`]. A repeat of one still
    /// pending sends nothing more: the first one's outcome answers both.
    pub(super) fn request_cancel(
        &mut self,
        request: &CancelOrderRequest,
    ) -> Result<(), RejectReason> {
        let order = self
            .client_order_ids
            .get(&request.internal_order_id)
            .and_then(|id| self.open.get_mut(id))
            .ok_or_else(|| {
                RejectReason::OrderNotLive(format!(
                    "order {} is not open on Gum",
                    request.internal_order_id
                ))
            })?;
        if !order.core.active() {
            // It left the book, but a fill of it is still on its way.
            return Err(RejectReason::OrderAlreadyFilled);
        }
        if !order.core.cancel_pending {
            order.core.cancel_pending = true;
            order.cancel_waiting = true;
            self.waiting.push_back(order.client_order_id);
        }
        Ok(())
    }

    /// Whether a cancel of this order is still to be sent.
    pub(super) fn cancel_waits(&self, id: &InternalOrderId) -> bool {
        self.client_order_ids
            .get(id)
            .and_then(|id| self.open.get(id))
            .is_some_and(|order| order.cancel_waiting)
    }

    /// The oldest cancel that can go now. A cancel that overtook its own
    /// placement would find nothing and leave the order resting, so it waits
    /// for the chain to accept the order.
    pub(super) fn next_cancel(&mut self, now: Instant) -> Option<(InternalOrderId, u64)> {
        let open = &self.open;
        self.waiting
            .retain(|id| open.get(id).is_some_and(|order| order.cancel_waiting));
        let at = self
            .waiting
            .iter()
            .position(|id| !self.open[id].unanswered())?;
        let id = self.waiting.remove(at)?;
        let order = self.open.get_mut(&id)?;
        order.cancel_waiting = false;
        // A cancel sent again after a rate limit gets no more time.
        order.due.get_or_insert(now + self.patience.answer);
        Some((order.core.id.clone(), id))
    }

    /// Why the session should reconnect and settle its orders, if Gum has
    /// left something unexplained for too long.
    pub(super) fn overdue(&mut self, now: Instant) -> Option<String> {
        if let Some(order) = self
            .open
            .values()
            .find(|order| order.due.is_some_and(|due| now >= due))
        {
            return Some(format!(
                "no outcome for order {} within {:?}",
                order.core.id, self.patience.answer
            ));
        }
        if self
            .position_off_since
            .is_some_and(|since| now >= since + self.patience.position)
        {
            return Some(format!(
                "Gum's position has differed from our fills ({}) for {:?}",
                self.units.position_text(self.position),
                self.patience.position
            ));
        }
        if self.position == 0 {
            // Gum says nothing more about a closed position.
            self.position_heard = None;
            return None;
        }
        let heard = *self.position_heard.get_or_insert(now);
        (now >= heard + self.patience.position).then(|| {
            format!(
                "Gum has not confirmed our position ({}) for {:?}",
                self.units.position_text(self.position),
                self.patience.position
            )
        })
    }

    /// A pushed position. It often arrives just before the fill that caused
    /// it, so only a lasting difference counts. Gum repeats the position every
    /// 2 s, but pushes a closed one only once: the fill must settle that.
    pub(super) fn on_position(
        &mut self,
        row: &rest::Position,
        now: Instant,
    ) -> Result<(), ExecutionError> {
        if row.symbol != self.symbol || row.isolated {
            return Ok(());
        }
        let position = row.lots(&self.units).map_err(ExecutionError::new)?;
        self.reported_position = Some(position);
        self.position_heard = Some(now);
        if position == self.position {
            self.position_off_since = None;
        } else {
            self.position_off_since.get_or_insert(now);
        }
        Ok(())
    }

    fn in_market(&self, event: &AccountEvent) -> bool {
        event
            .market
            .as_deref()
            .is_some_and(|market| market == self.symbol || market == self.market_address)
    }

    /// Whether `id` can be an order of this session that closed too long ago
    /// to be remembered.
    fn forgot(&self, id: u64) -> bool {
        id >= self.first_client_order_id && self.forgotten.is_some_and(|last| id <= last)
    }

    /// Find the order a placement or fill in our market belongs to. One that
    /// is not ours means something else trades this account.
    fn owner(&self, event: &AccountEvent) -> Result<Owner, ExecutionError> {
        if let Some(id) = event.client_order_id {
            if self.open.contains_key(&id) {
                return Ok(Owner::Open(id));
            }
            if self.closed.contains_key(&id) {
                return Ok(Owner::Closed(id));
            }
            if self.forgot(id) {
                return Ok(Owner::Past);
            }
        }
        if event.timestamp <= self.started_secs {
            return Ok(Owner::Past);
        }
        Err(ExecutionError::new(format!(
            "Gum reported a {} for order {:?}, which this strategy did not place",
            event.action, event.client_order_id
        )))
    }

    fn execution(&self, event: &AccountEvent, now: Timestamp) -> Result<Execution, ExecutionError> {
        if event.signature.is_empty() || event.base_lots == 0 || event.price_per_lot == 0 {
            return Err(ExecutionError::new(format!(
                "Gum fill without a transaction, size or price: {event:?}"
            )));
        }
        Ok(Execution {
            // One transaction can fill several orders, and one order against
            // several takers.
            id: format!(
                "{}:{}:{}",
                event.signature,
                event.maker_order_id.as_deref().unwrap_or_default(),
                event.taker_seq_num.unwrap_or_default()
            ),
            transaction: event.signature.clone(),
            lots: event.base_lots,
            price: self.units.price(event.price_per_lot),
            maker: event.taker.as_deref() != Some(self.account.as_str()),
            at: event.stamp(now),
        })
    }

    /// The filled quantity a `Cancel` event implies.
    fn total_filled(order: &Tracked, event: &AccountEvent) -> Result<u64, ExecutionError> {
        if event.reason.as_deref() == Some("Liquidation") {
            return Err(ExecutionError::new(format!(
                "Gum liquidated the account and canceled order {}",
                order.core.id
            )));
        }
        order
            .core
            .quantity
            .checked_sub(event.base_lots)
            .ok_or_else(|| ExecutionError::new("Gum canceled more than an order's size"))
    }

    pub(super) fn on_event(
        &mut self,
        event: &AccountEvent,
        now_ts: Timestamp,
        now: Instant,
    ) -> Result<Reaction, ExecutionError> {
        let mut reaction = Reaction::default();
        let mut actions = Vec::new();
        let at = event.stamp(now_ts);
        match event.action.as_str() {
            "Submit" if self.in_market(event) => {
                if let Some(id) = self.accepted(event)? {
                    let order = self.open.get_mut(&id).expect("open order");
                    let venue = order.venue_order_id();
                    order
                        .core
                        .accept(&venue, &mut actions)
                        .map_err(ExecutionError::new)?;
                    self.placed(id);
                    reaction.events = self.publish(id, actions, None, at)?;
                }
            }
            "Fill" if self.in_market(event) => {
                if let Some((id, execution)) = self.filled(event, now_ts)? {
                    let order = self.open.get_mut(&id).expect("open order");
                    let fill = Fill {
                        order: order.core.id.clone(),
                        venue: order.venue_order_id(),
                        trade: execution.id.clone(),
                        quantity: execution.lots,
                    };
                    order
                        .core
                        .execute(&fill, &mut actions)
                        .map_err(ExecutionError::new)?;
                    self.placed(id);
                    reaction.events = self.publish(id, actions, Some(&execution), at)?;
                }
            }
            "Cancel" => {
                let answer = self.patience.answer;
                let Some(order) = self.open_order(event) else {
                    return Ok(reaction);
                };
                let total = Self::total_filled(order, event)?;
                let venue = order.venue_order_id();
                order.closed_at.get_or_insert(at);
                order
                    .core
                    .close(&venue, Some(total), &mut actions)
                    .map_err(ExecutionError::new)?;
                order.cancel_waiting = false;
                // Fills can still be on their way, but not for long.
                order.due = Some(now + answer);
                let id = order.client_order_id;
                reaction.events = self.publish(id, actions, None, at)?;
            }
            "Error" => {
                let error = event.error.as_deref().unwrap_or("no reason given");
                let Some(order) = self.open_order(event) else {
                    return Ok(reaction);
                };
                let id = order.client_order_id;
                if order.unanswered() && !not_found(error) {
                    reaction.events = self.reject(id, reject_reason(error), at)?;
                } else if order.core.cancel_pending && !order.cancel_waiting && !not_found(error) {
                    reaction.events.push(self.cancel_failed(id, error, at));
                }
                // A cancel that finds nothing lost to a fill or an expiry,
                // whose own event ends the order. `due` bounds the wait.
            }
            _ => {}
        }
        Ok(reaction)
    }

    /// Gum's answer to a request. Success only means it was queued.
    pub(super) fn on_reply(
        &mut self,
        request: Request,
        refusal: Option<&str>,
        now_ts: Timestamp,
    ) -> Result<Reaction, ExecutionError> {
        let mut reaction = Reaction::default();
        // The same signature was accepted before, so its outcome is still due.
        let Some(error) = refusal.filter(|error| !is_duplicate(error)) else {
            return Ok(reaction);
        };
        let reason = reject_reason(error);
        reaction.throttled = matches!(reason, RejectReason::RateLimited(_));
        let at = Stamp::Local(now_ts);
        match request {
            Request::Place(id) => {
                if let Some(order) = self.open.get(&id) {
                    if !order.unanswered() {
                        return Err(ExecutionError::new(format!(
                            "Gum refused order {} after accepting it: {error}",
                            order.core.id
                        )));
                    }
                    reaction.events = self.reject(id, reason, at)?;
                }
            }
            Request::Cancel(id) => {
                let Some(order) = self
                    .open
                    .get_mut(&id)
                    .filter(|order| order.core.active() && order.core.cancel_pending)
                else {
                    return Ok(reaction);
                };
                if reaction.throttled {
                    // Nothing was queued, so send it again after the limit.
                    order.cancel_waiting = true;
                    self.waiting.push_back(id);
                } else {
                    reaction.events.push(self.cancel_failed(id, error, at));
                }
            }
        }
        Ok(reaction)
    }

    fn open_order(&mut self, event: &AccountEvent) -> Option<&mut Tracked> {
        self.open.get_mut(&event.client_order_id?)
    }

    /// The open order a `Submit` event accepts, if it is news.
    fn accepted(&self, event: &AccountEvent) -> Result<Option<u64>, ExecutionError> {
        match self.owner(event)? {
            Owner::Open(id) => Ok(Some(id)),
            Owner::Closed(id) if matches!(self.closed[&id].core.state, OrderState::Rejected) => {
                Err(ExecutionError::new(format!(
                    "Gum accepted order {} after it was rejected",
                    self.closed[&id].core.id
                )))
            }
            Owner::Closed(_) | Owner::Past => Ok(None),
        }
    }

    /// The open order a `Fill` event belongs to and what it adds, if anything.
    fn filled(
        &mut self,
        event: &AccountEvent,
        now: Timestamp,
    ) -> Result<Option<(u64, Execution)>, ExecutionError> {
        let owner = self.owner(event)?;
        let execution = self.execution(event, now)?;
        match owner {
            Owner::Open(id) => {
                let order = self.open.get_mut(&id).expect("open order");
                Ok(order.streamed(event, execution).map(|fill| (id, fill)))
            }
            Owner::Closed(id) => {
                let order = self.closed.get_mut(&id).expect("closed order");
                match order.streamed(event, execution) {
                    None => Ok(None),
                    Some(_) => Err(ExecutionError::new(format!(
                        "Gum filled order {} after it closed",
                        order.core.id
                    ))),
                }
            }
            Owner::Past => Ok(None),
        }
    }

    /// The chain has the order, so nothing more is owed unless it is
    /// immediate-or-cancel, already closed, or has a cancel out.
    fn placed(&mut self, id: u64) {
        let order = self.open.get_mut(&id).expect("open order");
        let resting = matches!(order.core.state, OrderState::Accepted(_)) && !order.core.ioc;
        if resting && (!order.core.cancel_pending || order.cancel_waiting) {
            order.due = None;
        }
    }

    fn reject(
        &mut self,
        id: u64,
        reason: RejectReason,
        at: Stamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let order = self.open.get_mut(&id).expect("open order");
        order.core.fills.reject().map_err(ExecutionError::new)?;
        order.core.state = OrderState::Rejected;
        let event = rejected(&order.core.id, reason, at);
        self.close(id);
        Ok(vec![event])
    }

    fn cancel_failed(&mut self, id: u64, error: &str, at: Stamp) -> VenueEvent {
        let order = self.open.get_mut(&id).expect("open order");
        order.core.cancel_pending = false;
        order.cancel_waiting = false;
        order.due = None;
        at.event(OrderEvent::CancelRejected {
            timestamp: at.timestamp(),
            internal_order_id: order.core.id.clone(),
            reason: reject_reason(error),
            transaction_hash: None,
        })
    }

    /// Turn the ledger's decisions about one open order into events. `at` is
    /// when the message that caused them happened.
    fn publish(
        &mut self,
        id: u64,
        actions: Vec<Action>,
        execution: Option<&Execution>,
        at: Stamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::with_capacity(actions.len());
        for action in actions {
            events.push(match action {
                Action::Filled(_) => {
                    let execution = execution.expect("a fill causes the action");
                    let order = &self.open[&id].core;
                    let left_book = order.fills.executed() == order.quantity;
                    self.publish_fill(id, execution, left_book)
                }
                Action::Accepted(..) => action.order_event(at, still_open)?,
                // The last fill of a canceled order can follow the cancel.
                _ => {
                    let closed = self.open[&id].closed_at.unwrap_or(at);
                    action.order_event(closed, still_open)?
                }
            });
        }
        if self.open[&id].core.accounted() {
            self.close(id);
        }
        Ok(events)
    }

    fn publish_fill(&mut self, id: u64, execution: &Execution, left_book: bool) -> VenueEvent {
        let order = &self.open[&id].core;
        let lots = i128::from(execution.lots);
        self.position += match order.side {
            Side::Buy => lots,
            Side::Sell => -lots,
        };
        if self.reported_position == Some(self.position) {
            self.position_off_since = None;
        }
        let quantity = self.units.quantity(execution.lots);
        let (liquidity, bps) = if execution.maker {
            (FillLiquidity::Passive, self.fees.maker_bps())
        } else {
            (FillLiquidity::Aggressive, self.fees.taker_bps())
        };
        execution.at.event(OrderEvent::Filled {
            timestamp: execution.at.timestamp(),
            internal_order_id: order.id.clone(),
            fill_id: execution.id.clone(),
            liquidity,
            side: order.side,
            price: execution.price,
            quantity,
            fee_quote: execution.price * quantity * bps / 10_000.0,
            transaction_hash: Some(execution.transaction.clone()),
            left_book,
        })
    }

    fn close(&mut self, id: u64) {
        let Some(mut order) = self.open.remove(&id) else {
            return;
        };
        self.client_order_ids.remove(&order.core.id);
        order.cancel_waiting = false;
        order.due = None;
        self.closed.insert(id, order);
        self.closed_order.push_back(id);
        if self.closed_order.len() > REMEMBERED
            && let Some(oldest) = self.closed_order.pop_front()
        {
            self.closed.remove(&oldest);
            self.forgotten = self.forgotten.max(Some(oldest));
        }
    }
}

fn rejected(id: &InternalOrderId, reason: RejectReason, at: Stamp) -> VenueEvent {
    at.event(OrderEvent::Rejected {
        timestamp: at.timestamp(),
        internal_order_id: id.clone(),
        reason,
        transaction_hash: None,
    })
}

fn still_open() -> RejectReason {
    RejectReason::NotSent("order still open after reconnect".into())
}

/// The chain's answer to a cancel of an order that is not on the book. It is
/// never the outcome of a placement.
fn not_found(error: &str) -> bool {
    error.contains("OrderNotFound")
}

fn is_duplicate(error: &str) -> bool {
    error.contains("Duplicate signature")
}

/// Gum's words for a refusal, over the socket or on chain.
fn reject_reason(error: &str) -> RejectReason {
    let reason = format!("{VENUE}: {error}");
    if [
        "Rate limit exceeded",
        "Too many in-flight requests",
        "Server busy",
    ]
    .iter()
    .any(|limit| error.contains(limit))
    {
        RejectReason::RateLimited(reason)
    } else if error.contains("PostOnlyOrderWouldMatch") {
        RejectReason::PostOnlyWouldCross(reason)
    } else if not_found(error) {
        RejectReason::OrderNotLive(reason)
    } else {
        // Margin, position limits, price bands and trading halts.
        RejectReason::VenueError(reason)
    }
}

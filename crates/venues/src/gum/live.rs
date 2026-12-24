//! Gum order entry over its WebSocket, on a worker thread.
//!
//! Startup finds the wallet's trading account, cancels the orders it already
//! rests in the market (see [`crate::resting_at_startup`]), reads its
//! position, and subscribes to blockhashes, account events and positions.
//! After that the worker signs and sends the strategy's requests as they
//! come, and turns account events into order events.
//!
//! A lost or silent connection is recovered: the worker reconnects and
//! settles the open orders from Gum's open orders, order history and position
//! (see [`super::orders::recovery`]), keeping those that still rest. Gum has
//! no dead man's switch, so a recovery that drags on cancels everything over
//! HTTP. Anything the order state cannot account for is fatal, and so is a
//! recovery that fails. On a fatal, and at shutdown with orders open, the
//! worker cancels the market over HTTP and confirms that nothing rests.

use super::orders::recovery::{Evidence, Recovery};
use super::orders::{GumOrders, Patience, Setup};
use super::rest::{self, Rest};
use super::units::Units;
use super::wire::{self, Message, Sender};
use super::{MarketDefinition, VENUE};
use crate::live_session::{
    Interrupt, RecoveryLimits, SessionEnd, Socket, connect, disconnected,
    drain_commands_after_fatal, drain_commands_during_recovery, fatal, read_frame,
    reject_command_during_recovery, retry_until_or_shutdown, send_json, send_text, spawn_session,
    wait_poll_commands, within,
};
use crate::recovery::{Reply, Step};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::solana::{Pubkey, SolanaSigner};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{FutureExt, SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, FeeBps, RejectReason, SubmitOrderRequest};
use serde_json::json;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, sleep_until};
use tokio_tungstenite::tungstenite;

#[cfg(test)]
mod checks;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// Bounds subscribing and receiving the first blockhash.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const PING_INTERVAL: Duration = Duration::from_secs(20);
/// How often the worker looks for orders and connections gone quiet.
const TICK: Duration = Duration::from_millis(250);

/// Everything the venue needs to trade one Gum market.
pub struct GumLiveConfig {
    pub instrument: InstrumentId,
    pub definition: MarketDefinition,
    pub tick_size: f64,
    pub rest_url: String,
    pub websocket_url: String,
    pub signer: SolanaSigner,
    /// The cross-margin subaccount to trade.
    pub subaccount_id: u8,
    /// What a fill costs; Gum's fill events do not say.
    pub fees: FeeBps,
    /// Whole seconds after which the chain removes a resting order.
    pub order_ttl: Option<u32>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Limits {
    pub recovery: RecoveryLimits,
    pub patience: Patience,
    /// No new blockhash for this long means the connection is dead.
    pub silence: Duration,
    /// How long an unsettled recovery leaves old quotes resting.
    pub protect: Duration,
    /// How long to hold requests after Gum's rate limit refuses one.
    pub cooldown: Duration,
    /// How long the closing sweep keeps trying while orders still rest.
    pub sweep: Duration,
    /// How long to wait for the last events once nothing rests.
    pub report: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            recovery: RecoveryLimits {
                // Longer than a lost placement can take to land.
                settle: Duration::from_secs(90),
                ..RecoveryLimits::default()
            },
            patience: Patience {
                answer: Duration::from_secs(10),
                landing: Duration::from_secs(60),
                position: Duration::from_secs(10),
            },
            silence: Duration::from_secs(10),
            protect: Duration::from_secs(5),
            cooldown: Duration::from_secs(1),
            sweep: Duration::from_secs(15),
            // Twice the longest delay seen on live accounts.
            report: Duration::from_secs(3),
        }
    }
}

/// Check the account, cancel its resting orders and start the worker.
pub fn connect_gum_live_venue(config: GumLiveConfig) -> Result<WorkerVenue, ExecutionError> {
    spawn_live_venue_with(config, Limits::default())
}

pub(super) fn spawn_live_venue_with(
    config: GumLiveConfig,
    limits: Limits,
) -> Result<WorkerVenue, ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session(
        VENUE,
        "gum-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| start(runtime, config, limits, command_rx, output).map(Session::run),
    )
    .map(WorkerVenue::with_verified_shutdown)
}

/// The one account and market this worker trades, over HTTP.
struct AccountRest {
    rest: Rest,
    sender: Sender,
    cooldown: Duration,
    /// Gum's rate limit refused a request, over HTTP or the socket. They share
    /// one quota, so neither sends another before then.
    held_until: Mutex<Option<Instant>>,
}

impl AccountRest {
    async fn open_orders(&self) -> Result<Vec<rest::OpenOrder>, String> {
        self.rest.open_orders(&self.sender.account).await
    }

    fn hold(&self) {
        *self.held_until.lock().expect("lock") = Some(Instant::now() + self.cooldown);
    }

    fn held_until(&self) -> Option<Instant> {
        let until = *self.held_until.lock().expect("lock");
        until.filter(|until| Instant::now() < *until)
    }

    async fn cancel_all(&self) -> Result<(), String> {
        while let Some(until) = self.held_until() {
            sleep_until(until).await;
        }
        let sender = &self.sender;
        let result = self
            .rest
            .cancel_all(
                &sender.signer,
                &sender.account,
                sender.subaccount_id,
                &sender.symbol,
            )
            .await;
        if let Err(error) = &result
            && error.contains("HTTP 429")
        {
            self.hold();
        }
        result
    }

    /// Cancel everything each `period`, for as long as this runs.
    async fn keep_canceling(&self, period: Duration) -> Infallible {
        loop {
            sleep(period).await;
            eprintln!("{VENUE}: recovery is taking long; canceling every resting order");
            if let Err(error) = self.cancel_all().await {
                eprintln!("{VENUE}: cannot cancel during recovery: {error}");
            }
        }
    }
}

struct StartupResting<'a> {
    runtime: &'a Runtime,
    account: &'a AccountRest,
}

impl RestingAtStartup for StartupResting<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        let rows = self
            .runtime
            .block_on(self.account.open_orders())
            .map_err(ExecutionError::new)?;
        // A cancel-all of the cross account leaves an isolated order resting.
        let (own, other): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|row| row.symbol == self.account.sender.symbol && !row.isolated);
        let other: Vec<String> = other
            .iter()
            .map(|row| {
                let margin = if row.isolated { " (isolated)" } else { "" };
                format!("{} order {}{margin}", row.symbol, row.order_id)
            })
            .collect();
        let refusal = (!other.is_empty()).then(|| {
            ExecutionError::new(format!(
                "the Gum account rests orders this strategy does not manage: {}",
                other.join(", ")
            ))
        });
        let own = own.into_iter().map(|row| row.order_id).collect();
        Ok(RestingOrders::with_other_market(own, refusal))
    }

    fn cancel(&mut self, _orders: &[String]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(self.account.cancel_all())
            .map_err(ExecutionError::new)
    }
}

fn start(
    runtime: &Runtime,
    config: GumLiveConfig,
    limits: Limits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<Session, String> {
    let definition = &config.definition;
    if definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "Gum market {} is {}, not {}",
            definition.symbol, definition.instrument, config.instrument
        ));
    }
    let units = Units::new(definition)?;
    units.check_tick_size(config.tick_size)?;

    let rest = Rest::new(&config.rest_url)?;
    let accounts = runtime.block_on(rest.accounts(&config.signer.pubkey()))?;
    let account = rest::cross_account(&accounts, config.subaccount_id)?.pubkey;
    let account = Arc::new(AccountRest {
        rest,
        sender: Sender::new(
            config.signer,
            account,
            config.subaccount_id,
            definition.symbol.clone(),
        ),
        cooldown: limits.cooldown,
        held_until: Mutex::new(None),
    });
    let mut resting = StartupResting {
        runtime,
        account: &account,
    };
    cancel_resting_at_startup(&mut resting, VENUE).map_err(|error| error.to_string())?;

    let symbol = &account.sender.symbol;
    let triggers = runtime.block_on(account.rest.armed_triggers(&account.sender.account))?;
    if triggers.contains(symbol) {
        return Err(format!(
            "the account has a take-profit or stop-loss armed in {symbol}; remove it first"
        ));
    }
    // An order that an earlier process sent just before it died can land after
    // the first look. From here on events report it, so look once more.
    let started = now_timestamp_ns();
    let connection =
        runtime.block_on(open_session(&config.websocket_url, &account.sender.account))?;
    cancel_resting_at_startup(&mut resting, VENUE).map_err(|error| error.to_string())?;

    let positions = runtime.block_on(account.rest.positions(&account.sender.account))?;
    if positions
        .iter()
        .any(|row| row.symbol == *symbol && row.isolated)
    {
        return Err(format!(
            "the account holds an isolated-margin {symbol} position; close it first"
        ));
    }
    let position = rest::position_lots(&positions, symbol, &units)?;
    // Only a warning rides on this, so a failed read does not stop startup.
    match runtime.block_on(account.rest.recent_history(&account.sender.account, symbol)) {
        Ok(history) => {
            if let Some(warning) = rest::fee_warning(&history, config.fees) {
                eprintln!("{VENUE}: reported fees will be wrong: {warning}");
            }
        }
        Err(error) => eprintln!("{VENUE}: cannot check the configured fees: {error}"),
    }

    let orders = GumOrders::new(
        definition,
        Setup {
            instrument: config.instrument,
            account: account.sender.account.to_string(),
            units,
            fees: config.fees,
            order_ttl: config.order_ttl,
            patience: limits.patience,
            position,
            now: started,
        },
    );
    Ok(Session {
        websocket_url: config.websocket_url,
        account,
        orders,
        blockhash: connection.blockhash,
        connection: Some(connection),
        untimed: UntimedRequests::default(),
        limits,
        commands,
        output,
    })
}

/// The latest blockhash, and when it was new.
#[derive(Clone, Copy)]
struct Blockhash {
    hash: Pubkey,
    since: Instant,
}

impl Blockhash {
    fn update(&mut self, hash: Pubkey) {
        if self.hash != hash {
            *self = Self {
                hash,
                since: Instant::now(),
            };
        }
    }
}

struct Connection {
    socket: Socket,
    blockhash: Blockhash,
    /// Account messages that came before the handshake finished.
    early: Vec<Message>,
}

/// Connect, subscribe, and wait for every confirmation and a blockhash.
async fn open_session(url: &str, account: &Pubkey) -> Result<Connection, String> {
    let mut socket = connect(url).await?;
    let subscriptions = [
        json!({"type": "blockhash"}),
        json!({"type": "tradingAccountEvents", "pubkey": account}),
        json!({"type": "positions", "pubkey": account}),
    ];
    let mut unconfirmed: Vec<String> = Vec::new();
    for subscription in &subscriptions {
        unconfirmed.push(subscription["type"].as_str().expect("literal").to_owned());
        let request = json!({"method": "subscribe", "subscription": subscription});
        send_json(&mut socket, &request).await?;
    }
    let mut blockhash = None;
    let mut early = Vec::new();
    within(HANDSHAKE_TIMEOUT, "Gum subscriptions", async {
        while !unconfirmed.is_empty() || blockhash.is_none() {
            let frame = socket.next().await;
            let Some(text) = read_frame(&mut socket, frame, VENUE).await? else {
                continue;
            };
            match wire::parse(&text)? {
                Message::Blockhash(hash) => blockhash = Some(hash),
                Message::Subscribed(kind, None) => unconfirmed.retain(|other| *other != kind),
                Message::Subscribed(kind, Some(error)) => {
                    return Err(format!("Gum refused the {kind} subscription: {error}"));
                }
                Message::Error(error) => return Err(format!("Gum: {error}")),
                message => early.push(message),
            }
        }
        Ok(())
    })
    .await?;
    Ok(Connection {
        socket,
        blockhash: Blockhash {
            hash: blockhash.expect("waited for one"),
            since: Instant::now(),
        },
        early,
    })
}

struct Session {
    websocket_url: String,
    account: Arc<AccountRest>,
    orders: GumOrders,
    /// `None` only while recovering.
    connection: Option<Connection>,
    blockhash: Blockhash,
    /// Requests taken but not yet timed: timed when they go out, or as soon
    /// as nothing will be sent for them.
    untimed: UntimedRequests,
    limits: Limits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
}

/// Cancel every order in the market until none rests, and none that was sent
/// can still land, which is so from `landed` on.
async fn sweep(
    account: Arc<AccountRest>,
    landed: Option<Instant>,
    limits: Limits,
) -> Result<(), String> {
    let poll = limits.recovery.poll;
    let begun = Instant::now();
    let deadline = landed.map_or(begun, |landed| landed.max(begun)) + limits.sweep;
    loop {
        let swept = async {
            account.cancel_all().await?;
            sleep(poll).await;
            let rows = account.open_orders().await?;
            let symbol = &account.sender.symbol;
            match rows.iter().filter(|row| row.symbol == *symbol).count() {
                0 => Ok(()),
                count => Err(format!("{count} orders still rest")),
            }
        }
        .await;
        let now = Instant::now();
        match swept {
            Ok(()) if landed.is_none_or(|landed| now >= landed) => return Ok(()),
            Err(error) if now >= deadline => return Err(error),
            Err(error) => eprintln!("{VENUE}: closing sweep: {error}"),
            Ok(()) => {}
        }
        sleep(poll).await;
    }
}

impl Session {
    async fn run(mut self) {
        let (end, socket) = loop {
            let Some(mut connection) = self.connection.take() else {
                let error = ExecutionError::new("Gum session without a connection");
                break (fatal(error), None);
            };
            let end = self.trade(&mut connection).await;
            let SessionEnd::Disconnected(reason) = end else {
                break (end, Some(connection.socket));
            };
            eprintln!("{VENUE}: connection lost ({reason}); recovering");
            // Commands still queued as cancels get their answer from recovery.
            self.untimed.drain(&self.output);
            match self.recover(connection.socket).await {
                Ok(connection) => self.connection = Some(connection),
                Err(Interrupt::Shutdown) => break (SessionEnd::Shutdown, None),
                Err(Interrupt::Lost(reason)) => break (fatal(ExecutionError::new(reason)), None),
                Err(Interrupt::Failed(error)) => break (fatal(error), None),
            }
        };
        let failed = match end {
            SessionEnd::Fatal { error, .. } => {
                eprintln!("{VENUE}: stopping: {error}");
                self.output.stop(error);
                true
            }
            _ => false,
        };
        if (failed || self.orders.any_open())
            && let Err(error) = self.close_out(socket, failed).await
        {
            eprintln!("{VENUE}: orders may still rest ({error}); check the account by hand");
            self.output.cleanup_failed(ExecutionError::new(format!(
                "Gum could not confirm that no order rests: {error}"
            )));
        }
        self.untimed.drain(&self.output);
        if failed {
            drain_commands_after_fatal(&mut self.commands, &self.output).await;
        }
    }

    async fn trade(&mut self, connection: &mut Connection) -> SessionEnd {
        self.blockhash = connection.blockhash;
        for message in std::mem::take(&mut connection.early) {
            if let Err(end) = self.on_message(message) {
                return end;
            }
        }
        let socket = &mut connection.socket;
        let mut tick = tokio::time::interval(TICK);
        let mut ping = tokio::time::interval(PING_INTERVAL);
        loop {
            if let Err(end) = self.send_cancels(socket).await {
                return end;
            }
            let orders = &self.orders;
            self.untimed
                .settle(&self.output, |id| orders.cancel_waits(id));
            tokio::select! {
                biased;
                frame = socket.next() => {
                    let text = match read_frame(socket, frame, VENUE).await {
                        Ok(Some(text)) => text,
                        Ok(None) => continue,
                        Err(reason) => return disconnected(reason),
                    };
                    let handled = wire::parse(&text)
                        .map_err(disconnected)
                        .and_then(|message| self.on_message(message));
                    if let Err(end) = handled {
                        return end;
                    }
                }
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return SessionEnd::Shutdown;
                    };
                    if let Err(end) = self.on_command(socket, command).await {
                        return end;
                    }
                }
                _ = tick.tick() => {
                    let now = Instant::now();
                    if self.quiet(now) {
                        return disconnected(format!(
                            "no new blockhash for {:?}",
                            self.limits.silence
                        ));
                    }
                    if let Some(reason) = self.orders.overdue(now) {
                        return disconnected(reason);
                    }
                }
                _ = ping.tick() => {
                    let frame = tungstenite::Message::Ping(Vec::new().into());
                    if let Err(error) = socket.send(frame).await {
                        return disconnected(format!("ping failed: {error}"));
                    }
                }
            }
        }
    }

    /// Whether the blockhash is too old to sign with.
    fn quiet(&self, now: Instant) -> bool {
        now >= self.blockhash.since + self.limits.silence
    }

    fn on_message(&mut self, message: Message) -> Result<(), SessionEnd> {
        let (now_ts, now) = (now_timestamp_ns(), Instant::now());
        let reaction = match message {
            Message::Blockhash(hash) => {
                self.blockhash.update(hash);
                return Ok(());
            }
            Message::Event(event) => self.orders.on_event(&event, now_ts, now),
            Message::Position(row) => {
                return self.orders.on_position(&row, now).map_err(fatal);
            }
            Message::Reply(request, refusal) => {
                self.orders.on_reply(request, refusal.as_deref(), now_ts)
            }
            Message::Error(error) => {
                // It names no request, so an order it concerns goes overdue.
                eprintln!("{VENUE}: {error}");
                return Ok(());
            }
            Message::Subscribed(..) | Message::Other => return Ok(()),
        }
        .map_err(fatal)?;
        if reaction.throttled {
            eprintln!(
                "{VENUE}: rate limited; holding requests for {:?}",
                self.limits.cooldown
            );
            self.account.hold();
        }
        self.output.emit_all(reaction.events);
        Ok(())
    }

    async fn on_command(
        &mut self,
        socket: &mut Socket,
        command: WorkerCommand,
    ) -> Result<(), SessionEnd> {
        self.untimed.take(&command);
        let rejected = match &command {
            WorkerCommand::Submit(request) => return self.submit(socket, request).await,
            // `send_cancels` sends these before the next command is read.
            WorkerCommand::Cancel(request) => match self.orders.request_cancel(request) {
                Ok(()) => return Ok(()),
                Err(reason) => command.rejected(now_timestamp_ns(), reason),
            },
            WorkerCommand::CancelAll(requests) => requests
                .iter()
                .filter_map(|request| {
                    let reason = self.orders.request_cancel(request).err()?;
                    let command = WorkerCommand::Cancel(request.clone());
                    Some(command.rejected(now_timestamp_ns(), reason))
                })
                .flatten()
                .collect(),
            WorkerCommand::Replace(_) => command.rejected(
                now_timestamp_ns(),
                RejectReason::InvalidOrder("Gum has no order modify".to_owned()),
            ),
        };
        self.output.emit_all(rejected);
        Ok(())
    }

    async fn submit(
        &mut self,
        socket: &mut Socket,
        request: &SubmitOrderRequest,
    ) -> Result<(), SessionEnd> {
        let now = Instant::now();
        let order = if self.account.held_until().is_some() {
            Err(RejectReason::RateLimited(format!(
                "{VENUE}: holding orders after a rate limit"
            )))
        } else if self.quiet(now) {
            Err(RejectReason::NotSent(format!(
                "{VENUE}: no recent blockhash to sign with"
            )))
        } else {
            self.orders.submit(request, now_timestamp_ns(), now)
        };
        let order = match order {
            Ok(order) => order,
            Err(reason) => {
                let command = WorkerCommand::Submit(request.clone());
                self.output
                    .emit_all(command.rejected(now_timestamp_ns(), reason));
                return Ok(());
            }
        };
        let message = self.account.sender.place(&order, &self.blockhash.hash);
        self.send(socket, message, &request.internal_order_id).await
    }

    async fn send_cancels(&mut self, socket: &mut Socket) -> Result<(), SessionEnd> {
        loop {
            let now = Instant::now();
            if self.account.held_until().is_some() || self.quiet(now) {
                return Ok(());
            }
            let Some((id, client_order_id)) = self.orders.next_cancel(now) else {
                return Ok(());
            };
            let message = self
                .account
                .sender
                .cancel(client_order_id, &self.blockhash.hash);
            self.send(socket, message, &id).await?;
        }
    }

    /// Send a signed request. Signing is done, so the time is the write's.
    async fn send(
        &mut self,
        socket: &mut Socket,
        message: String,
        id: &monte_core::InternalOrderId,
    ) -> Result<(), SessionEnd> {
        let started = now_timestamp_ns();
        let sent = send_text(socket, message).await;
        let done = sent.is_ok().then(now_timestamp_ns);
        self.untimed.sent(&self.output, [id], started, done);
        sent.map_err(|error| disconnected(format!("send failed: {error}")))
    }

    /// Leave nothing resting, and report the fills that happen meanwhile for
    /// as long as the connection lasts.
    async fn close_out(&mut self, mut socket: Option<Socket>, failed: bool) -> Result<(), String> {
        if !failed {
            // One that lands after the sweep would be left resting.
            let unanswered = |orders: &GumOrders| orders.unanswered_until().is_some();
            let answer = self.limits.patience.answer;
            self.listen(&mut socket, answer, unanswered).await;
        }
        let sweep = sweep(
            Arc::clone(&self.account),
            self.orders.unanswered_until(),
            self.limits,
        );
        tokio::pin!(sweep);
        loop {
            tokio::select! {
                result = &mut sweep => {
                    result?;
                    break;
                }
                live = self.hear(&mut socket), if socket.is_some() => {
                    if !live {
                        socket = None;
                    }
                }
            }
        }
        self.listen(&mut socket, self.limits.report, GumOrders::any_open)
            .await;
        if self.orders.any_open() {
            eprintln!("{VENUE}: nothing rests, but the last fills may be missing from the results");
        }
        Ok(())
    }

    /// Take messages while `wanted` holds, up to `limit` or the end of the
    /// connection.
    async fn listen(
        &mut self,
        socket: &mut Option<Socket>,
        limit: Duration,
        wanted: impl Fn(&GumOrders) -> bool,
    ) {
        let _ = tokio::time::timeout(limit, async {
            while wanted(&self.orders) && self.hear(socket).await {}
        })
        .await;
    }

    /// Take one message. Returns whether more can follow.
    async fn hear(&mut self, socket: &mut Option<Socket>) -> bool {
        let Some(socket) = socket else {
            return false;
        };
        let frame = socket.next().await;
        let heard = match read_frame(socket, frame, VENUE).await {
            Ok(None) => Ok(()),
            Ok(Some(text)) => wire::parse(&text)
                .map_err(disconnected)
                .and_then(|message| self.on_message(message)),
            Err(reason) => Err(disconnected(reason)),
        };
        match heard {
            Ok(()) => true,
            Err(SessionEnd::Fatal { error, .. }) => {
                eprintln!("{VENUE}: while stopping: {error}");
                false
            }
            Err(_) => false,
        }
    }

    /// Keep what an account message says until recovery can weigh it.
    fn observe(&mut self, text: &str, evidence: &mut Vec<Evidence>) -> Result<(), Interrupt> {
        match wire::parse(text).map_err(Interrupt::Lost)? {
            Message::Blockhash(hash) => self.blockhash.update(hash),
            Message::Event(event) => evidence.push(Evidence::Event(event)),
            Message::Reply(request, Some(error)) => {
                evidence.push(Evidence::Refused(request, error));
            }
            // Recovery reads the position itself.
            _ => {}
        }
        Ok(())
    }

    async fn recover(&mut self, mut old: Socket) -> Result<Connection, Interrupt> {
        // Events can be queued on the old socket behind what ended it.
        let mut evidence = Vec::new();
        while let Some(Some(Ok(frame))) = old.next().now_or_never() {
            if let tungstenite::Message::Text(text) = frame {
                let _ = self.observe(&text, &mut evidence);
            }
        }
        drop(old);
        let account = Arc::clone(&self.account);
        let protect = self.limits.protect;
        tokio::select! {
            result = self.settle_all(evidence) => result,
            never = account.keep_canceling(protect) => match never {},
        }
    }

    async fn settle_all(&mut self, mut evidence: Vec<Evidence>) -> Result<Connection, Interrupt> {
        let deadline = Instant::now() + self.limits.recovery.reconnect;
        let mut connection = self.reconnect(deadline, &mut evidence).await?;
        let deadline = Instant::now() + self.limits.recovery.settle;
        let settled =
            tokio::time::timeout_at(deadline, self.settle(&mut connection, evidence, deadline))
                .await;
        settled.map_err(|_| {
            Interrupt::Failed(ExecutionError::new(
                "Gum orders still unsettled after a reconnect",
            ))
        })??;
        connection.blockhash = self.blockhash;
        Ok(connection)
    }

    async fn reconnect(
        &mut self,
        deadline: Instant,
        evidence: &mut Vec<Evidence>,
    ) -> Result<Connection, Interrupt> {
        let (url, account) = (&self.websocket_url, &self.account.sender.account);
        let mut connection = retry_until_or_shutdown(
            deadline,
            "Gum reconnect",
            &mut self.commands,
            &self.output,
            VENUE,
            async || open_session(url, account).await,
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(|error| Interrupt::Failed(ExecutionError::new(error)))?;
        self.blockhash = connection.blockhash;
        for message in connection.early.drain(..) {
            match message {
                Message::Event(event) => evidence.push(Evidence::Event(event)),
                Message::Reply(request, Some(error)) => {
                    evidence.push(Evidence::Refused(request, error));
                }
                _ => {}
            }
        }
        Ok(connection)
    }

    async fn settle(
        &mut self,
        connection: &mut Connection,
        mut evidence: Vec<Evidence>,
        deadline: Instant,
    ) -> Result<(), Interrupt> {
        let mut recovery = Recovery::start(&self.orders, deadline).map_err(Interrupt::Failed)?;
        while let Some(step) = recovery.episode.step {
            if step == Step::Connect {
                let poll = self.limits.recovery.poll;
                wait_poll_commands(poll, &mut self.commands, &self.output, VENUE).await?;
                *connection = self.reconnect(deadline, &mut evidence).await?;
                recovery
                    .episode
                    .reply(Reply::Connected)
                    .map_err(Interrupt::Failed)?;
                continue;
            }
            let stepped = self
                .settle_step(&mut connection.socket, &mut evidence, &mut recovery, step)
                .await;
            match stepped {
                Err(Interrupt::Lost(reason)) => {
                    eprintln!("{VENUE}: recovery interrupted ({reason}); reconnecting");
                    recovery.episode.lost().map_err(Interrupt::Failed)?;
                }
                other => other?,
            }
        }
        Ok(())
    }

    async fn settle_step(
        &mut self,
        socket: &mut Socket,
        evidence: &mut Vec<Evidence>,
        recovery: &mut Recovery,
        step: Step,
    ) -> Result<(), Interrupt> {
        let account = Arc::clone(&self.account);
        let (rest, address) = (&account.rest, &account.sender.account);
        match step {
            Step::Read => {
                let began = Instant::now();
                let Some(resting) = self.read(socket, evidence, account.open_orders()).await?
                else {
                    return Ok(());
                };
                let wanted = recovery
                    .unexplained(&self.orders, &resting)
                    .map_err(Interrupt::Failed)?;
                let history = if wanted.is_empty() {
                    Vec::new()
                } else {
                    let windows = Recovery::history_windows(&self.orders, &wanted);
                    let read = rest.find_orders(address, &account.sender.symbol, windows, wanted);
                    let Some(history) = self.read(socket, evidence, read).await? else {
                        return Ok(());
                    };
                    history
                };
                let events = recovery
                    .reconcile(
                        &mut self.orders,
                        began,
                        &resting,
                        &history,
                        evidence.drain(..),
                        now_timestamp_ns(),
                    )
                    .map_err(Interrupt::Failed)?;
                self.output.emit_all(events);
            }
            Step::Position => {
                let Some(positions) = self.read(socket, evidence, rest.positions(address)).await?
                else {
                    return Ok(());
                };
                if !evidence.is_empty() {
                    return recovery.episode.invalidate().map_err(Interrupt::Failed);
                }
                let position =
                    rest::position_lots(&positions, self.orders.symbol(), self.orders.units())
                        .map_err(Interrupt::Lost)?;
                recovery.position(position).map_err(Interrupt::Failed)?;
            }
            Step::Drain => {
                if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
                    return Err(Interrupt::Shutdown);
                }
                let events = recovery
                    .drain(&mut self.orders, now_timestamp_ns())
                    .map_err(Interrupt::Failed)?;
                self.output.emit_all(events);
            }
            Step::Connect | Step::Arm => unreachable!("handled by the caller, and never armed"),
        }
        if recovery.episode.step == Some(Step::Read) {
            let poll = self.limits.recovery.poll;
            self.monitor(socket, evidence, sleep(poll)).await?;
        }
        Ok(())
    }

    /// Run an HTTP read. `None` if it failed, after a pause: the connection is
    /// fine, so the caller only has to try the same step again.
    async fn read<T>(
        &mut self,
        socket: &mut Socket,
        evidence: &mut Vec<Evidence>,
        operation: impl Future<Output = Result<T, String>>,
    ) -> Result<Option<T>, Interrupt> {
        match self.monitor(socket, evidence, operation).await? {
            Ok(value) => Ok(Some(value)),
            Err(error) => {
                eprintln!("{VENUE}: recovery read failed: {error}");
                let poll = self.limits.recovery.poll;
                self.monitor(socket, evidence, sleep(poll)).await?;
                Ok(None)
            }
        }
    }

    /// Run `operation` while collecting account events and refusing commands.
    async fn monitor<T>(
        &mut self,
        socket: &mut Socket,
        evidence: &mut Vec<Evidence>,
        operation: impl Future<Output = T>,
    ) -> Result<T, Interrupt> {
        tokio::pin!(operation);
        loop {
            tokio::select! {
                biased;
                frame = socket.next() => {
                    let text = read_frame(socket, frame, VENUE).await.map_err(Interrupt::Lost)?;
                    if let Some(text) = text {
                        self.observe(&text, evidence)?;
                    }
                }
                command = self.commands.recv() => {
                    let command = command.ok_or(Interrupt::Shutdown)?;
                    reject_command_during_recovery(command, &self.output, VENUE);
                }
                result = &mut operation => return Ok(result),
            }
        }
    }
}

# Gum Perps Order Entry

Live trading of USDC perpetual futures on [Gum](https://github.com/jupnet/gum-perp-sdk). Each order is signed with a Jupnet wallet and sent over Gum's WebSocket. Trading needs no gas.

Gum answers a request in two steps. Its reply says only that the request was queued for the chain. An **account event** then says what the chain did with it: rested it, filled it, canceled it or refused it. The adapter believes only the second step.

| | |
| --- | --- |
| **Products & IDs** | USDC-settled perpetuals (`SOL` → `GUM.SOLUSDCP`) |
| **Transport** | One WebSocket for orders, account events, positions and blockhashes · REST for startup, recovery and the market-wide cancel (`gum-oe` worker) |
| **Auth & gas** | Ed25519 signature by the wallet in `STRATEGY_PRIVATE_KEY` · no gas |
| **Order types** | Limit (good til canceled, or for `order_ttl_ms`), post-only and immediate-or-cancel. Post-only is optional |
| **Client order IDs** | Yes, a `u64` chosen before sending. A cancel requested before the order is acknowledged waits for the acknowledgement |
| **Native modify** | No. `price_change_mode: modify` is refused |
| **Fills** | `Fill` account events. Order history supplies the ones missed while disconnected |
| **Fees** | Not in the fill event. Configured `maker_fee_bps` / `taker_fee_bps`, default `0.5` / `3.5` |
| **Position & margin** | Cross-margin only. The starting position is read from the account. Leverage is set in Gum, not here |
| **Startup** | Cancels the account's orders in this market. Orders in another market or on isolated margin, and an armed take-profit or stop-loss in this one, stop startup |
| **Shutdown** | One cancel per order, then a REST cancel-all and a check that nothing rests (`shutdown_grace_secs`: `10` s). The stop fails if the check does |
| **Dead-man switch** | None. Set `order_ttl_ms` so that the chain clears old orders by itself |
| **Reconnect & recovery** | Orders keep resting. The worker settles them from open orders, order history and the position before it trades again. A recovery that takes over 5 s cancels everything |
| **Market data** | [Gum Perps Market Data](../market-data/gum.md) · [Simulation](../market-data/gum.md#simulation) |

::: warning Watch out
- **Not yet traded live by Monte.** Signing is checked against Gum's own SDK, and the message formats against live accounts that anyone can read. No order has been sent. Start with the [live checks](#live-checks) and the smallest size.
- **Set `order_ttl_ms`.** Gum has no dead-man switch. If the strategy's machine dies, an order without a lifetime rests until someone cancels it.
- **Create and fund the trading account first**, in Gum's app. The adapter never creates an account, deposits, or changes leverage.
- **Leave leverage unset and Gum caps the position.** The cap is the first risk tier of the market ($10,000 for SOL in December 2026). Larger orders are then refused.
- **Orders under $5 are refused** by the adapter, including one that would close a small position.
- **One strategy per wallet**, even with different subaccounts. The adapter stops when it sees an order or fill in its market that it did not send.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### Endpoints & wire mapping

| Request | Sent as |
| --- | --- |
| Submit | WebSocket `post` with action `place`. `orderType` is `limit` or `postOnly`. `timeInForce` is `GTC`, `{"Seconds": N}` or `IOC` |
| Cancel | WebSocket `post` with action `cancel` and the order's `clientOrderId` |
| Cancel everything (startup, slow recovery, stopping) | `POST /order/cancel-all` for this subaccount and market |
| Modify | None. The request is refused (`InvalidOrder`) and the old order keeps resting |

The strategy sees these outcomes:

| Gum says | Strategy sees |
| --- | --- |
| Reply with `success: true` | Nothing yet. The request was only queued |
| Reply with `success: false` | `Rejected`, or `CancelRejected` for a cancel |
| `Submit` event | `Accepted`. An immediate-or-cancel order gets one too, before its fills |
| `Fill` event | `Filled` |
| `Cancel` event | `CancelAccepted` if we asked for it, otherwise `Expired` |
| `Error` event | `Rejected` for a placement. For a cancel, see below |

### Order mechanics

- **Client order IDs** are the time of submission in nanoseconds, so they never repeat across restarts. They also tell recovery how far back to search. The same number serves as the venue order ID.
- **Cancels wait for the acknowledgement.** The chain answers a cancel that overtakes its own order with `OrderNotFound`, and the order would then rest uncanceled.
- **A cancel can lose to a fill.** `OrderNotFound` then means the order has already ended, and the `Fill` or `Cancel` event that ended it is on its way. The strategy hears nothing until that event arrives. A cancel requested after the order left the book, while one of its fills is still missing, is refused as `OrderAlreadyFilled`.
- **Prices and sizes** must land on the market's tick and quantity step, which are read at startup. The adapter refuses anything else, and anything under Gum's minimums. It never rounds. For example, SOL traded in ticks of 0.001 and steps of 0.01 in December 2026, with a $5 minimum.
- **Limits the chain checks.** Gum also refuses limit orders too far from the mark price (10% for SOL), oversized orders and orders without enough margin. These come back as `VenueError` with Gum's reason. Simulation does not model them.
- **Lifetime.** With `order_ttl_ms: 60000`, a resting order leaves the book 60 s after it lands, and the strategy sees `Expired`. Gum says it sends that event within a few seconds, so the strategy can briefly believe that an expired order still rests.

## Fills and Fees

- **Naming a fill.** One transaction can fill several orders, and one order several times. A fill's ID is therefore the transaction's signature, the resting order's ID and the incoming order's sequence number. A repeated ID is counted once.
- **Maker or taker.** We were the taker if the event's `taker` is our trading account.
- **Fees are computed, not reported.** Each fill is charged `price × quantity × bps / 10,000`. Buying 1 SOL at $60 as the taker costs 60 × 3.5 / 10,000 = $0.021. Order history does show the real fee, so startup compares the account's latest fills with the configured rates and logs a warning if they differ.
- **Fills found after a disconnect** come from order history, which lists them by transaction. If the stream has already reported part of a transaction, only the rest is added, at the average price of what was missing.
- **A total closes the order.** A `Cancel` event says how much of the order was left. If that implies a fill that has not arrived, the cancel is held back until the fill does.

## Position and Margin

- **Starting position:** the account's cross-margin position in the instrument. See [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Continuous check:** Gum pushes the position over the same WebSocket, every 2 s or so while one is open. The worker treats the connection as lost and recovers if the position differs from the sum of our fills for 10 s, or if Gum is silent about an open position for that long.
- **Cross margin only.** Orders draw on the collateral of one subaccount (`subaccount_id`). An isolated-margin position in the market stops startup.
- **Leverage** is a setting of the account in Gum. The adapter neither reads nor changes it.
- **Wallet telemetry** reports the subaccount's USDC collateral and its position.

## Startup and Shutdown

Startup, before any order:

1. Locks the wallet, so that a second process on the same machine cannot trade it.
2. Reads the market from `GET /markets` and checks it against `instrument` and `tick_size`.
3. Finds the wallet's cross-margin trading account for `subaccount_id`.
4. Cancels the account's orders in this market and confirms that none rest. If orders rest in another market or on isolated margin, it then refuses to start.
5. Refuses to start if a take-profit or stop-loss is armed in this market. It would trade the position behind the strategy's back.
6. Connects, subscribes, and waits for the first blockhash.
7. Repeats step 4. An order that an earlier process sent just before it died can land after the first look.
8. Reads the position, and compares recent fees with the configured ones.

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels each open order. The worker then waits up to 10 s for placements still unanswered. If anything may still rest, it sends cancel-all over REST until the account shows no orders in the market. Fills that happen meanwhile are still reported |
| **Unanswered placement at shutdown** | The sweep continues until the placement can no longer land, up to 60 s after it was signed. A stop can then outlast the service's 60 s `TimeoutStopSec`, and systemd kills the process |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) bounds the wait for the strategy's own cancels, not the sweep |
| **Fatal error** | Same sweep, even if the strategy knows of no open order |
| **Sweep that fails** | If nothing confirms within 15 s that no order rests, the stop is reported as failed and the log says to check the account by hand |
| **Dead-man switch** | None |

## Failures and Recovery

A connection counts as lost when the socket closes, when no new blockhash arrives for 10 s (they normally come several times a second), when a request has no outcome after 10 s, or when the [position check](#position-and-margin) fails.

Gum does not resend the events missed in between. The worker reconnects and rebuilds them:

1. It refuses new requests as `Reconnecting` and leaves the resting orders alone.
2. It reads the open orders. An order that still rests with the fills we know of needs nothing more.
3. It looks up every other order in the order history, around the time it was sent. History supplies missed fills and cancels.
4. It compares the position with the fills. If they disagree, it reads everything again.
5. When everything agrees, it returns unanswered cancels to the strategy as `CancelRejected` and resumes.

A read that fails is retried on the same connection.

For example, suppose an order for 1.5 SOL was sent just before the socket dropped. If history shows it filled, the strategy gets `Accepted` and `Filled`. If neither the book nor history shows it, the worker keeps looking until 60 s after it was signed. By then the signature can no longer be valid, and the strategy gets `Rejected`.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Lost connection** | Recoverable | Reconnects for up to 60 s, then settles for up to 90 s, as above. Fatal if either runs out |
| **Recovery longer than 5 s** | Recoverable | Cancels every order in the market over REST, and again every 5 s, so that old quotes do not stay exposed |
| **Rate limit** | Backoff | See below |
| **Post-only order would cross** | Reject | `PostOnlyWouldCross` |
| **Margin, price band or size limit** | Reject | `VenueError` with Gum's reason |
| **Stale blockhash** | Reject | A submit is refused as `NotSent`. Cancels wait for a new blockhash |
| **An event for an order in our market that we did not send** | Fatal | Sweeps and stops |
| **Liquidation** | Fatal | Sweeps and stops |
| **Position still unexplained after recovery** | Fatal | Sweeps and stops |

**Rate limits.** Gum allows a wallet 100 order actions per second, with bursts of 200. Submits, cancels and cancel-alls share that quota, over WebSocket and REST alike. After a refusal on either, the worker holds every request for 1 s, which is the wait Gum asks for. Submits made in that time are refused as `RateLimited`, which triggers the strategy's [backoff](../../architecture/prod-strategy-architecture.md#rate-limits). Cancels stay queued and go out afterwards, including the one that was refused. A cancel that is still being refused after 10 s starts a recovery. Reconnecting does not shorten the wait. Account reads have a separate limit (`x-ratelimit-limit: 1000` per minute, seen on the live API).

## Timestamps

- `send_start_ts` and `send_done_ts` surround the write to the WebSocket, after signing. A request that is never sent has neither. See [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps).
- `venue_ts` is the time Gum sent the event, in milliseconds. The chain's own time has only whole seconds. On 85,000 live events the message left Gum 0.2–1.4 s after the start of that second.
- An event sent more than 3 s after its chain time is a late delivery, so it keeps the chain time. So do the fills recovered from order history.
- Refusals in a WebSocket reply carry no venue time.

## Configuration

```json
{
  "strategy_id": "Strategy:gum_sol",
  "venue": {
    "type": "Gum",
    "instrument": "GUM.SOLUSDCP",
    "tick_size": 0.001,
    "order_ttl_ms": 60000,
    "max_order_quantity": 1,
    "max_order_quote_notional": 100
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `GUM.<SYMBOL>USDCP`. Gum's symbol is derived from it |
| `tick_size` | Yes | — | A whole number of the market's ticks, checked at startup |
| `subaccount_id` | No | `0` | Cross-margin subaccount, `0` to `199`. It must exist already |
| `order_ttl_ms` | No | *(none)* | How long a resting order lives, in whole seconds. Unset, orders rest until canceled |
| `maker_fee_bps` | No | `0.5` | Charged to each maker fill |
| `taker_fee_bps` | No | `3.5` | Charged to each taker fill |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Per-order size cap, in base units |
| `max_order_quote_notional` | No | *(none)* | Per-order value cap, in USDC |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Variable that holds the wallet key. No other venue may use the same key |
| `rest_url` | No | `https://api.gum.ag/perps` | |
| `websocket_url` | No | `wss://api.gum.ag/perps/ws` | |

### Secrets (`secrets.env`)

| Environment variable | Required | Notes |
| --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | Yes, or `private_key_env` | The wallet's 64-byte secret key, in base58 or as a JSON byte array. Jupnet uses the same keys and addresses as Solana |

## Implementation Notes

| Component | Path |
| --- | --- |
| Worker, startup, recovery loop, sweeps | `crates/venues/src/gum/live.rs` |
| Order state and reject mapping | `crates/venues/src/gum/orders.rs` |
| Settling after a disconnect | `crates/venues/src/gum/orders/recovery.rs` (see the [recovery notes](https://github.com/monad-xyz/monte/blob/main/crates/venues/src/recovery/README.md)) |
| WebSocket messages | `crates/venues/src/gum/wire.rs` |
| Signed bytes, pinned to the SDK's vectors | `crates/venues/src/gum/signing.rs` |
| Lots, ticks and minimums | `crates/venues/src/gum/units.rs` |
| REST reads and cancel-all | `crates/venues/src/gum/rest.rs` |
| Config and runtime wiring | `crates/config/src/venues/gum.rs`, `crates/runtime/src/gum.rs` |
| Tests against a fake Gum | `crates/venues/src/gum/order_entry_tests.rs` |

### Live checks

Gum has no testnet. These tests are skipped by default. The first sends nothing and needs only the address of a trading account. The other two trade real money, so use a wallet that holds only what it may lose.

```sh
GUM_TEST_ACCOUNT=<address> cargo test -p monte-venues gum::live::checks::reads -- --ignored --nocapture
GUM_TEST_KEY=<base58 key> cargo test -p monte-venues gum::live::checks::rests -- --ignored --nocapture
GUM_TEST_KEY=<base58 key> cargo test -p monte-venues gum::live::checks::fills -- --ignored --nocapture
```

- `rests` places a $6 post-only buy 3% under the market, cancels it, and checks that a crossing post-only order is refused.
- `fills` buys $6 of SOL and sells it back, then lets an order that cannot match expire. It costs the spread and two taker fees.

`GUM_TEST_SUBACCOUNT` picks a subaccount other than `0`.

### Transport choices

**WebSocket or REST.** Gum takes orders over REST as well, under the same rate limit. The worker needs the WebSocket anyway for account events and blockhashes. Sending on it avoids a second connection. The two have not been timed against each other with real orders.

**Batches.** Gum's batch endpoint exists only over REST, and each order in it counts as one action against the rate limit. The worker sends each request on its own as soon as it arrives.

::: details Blockhashes and signature lifetime
Every request signs a recent **blockhash**, a value that changes with each block. It makes a signature valid for a short time only. Gum's documentation puts that at about 45 s. The worker signs with the newest blockhash the socket pushed, and assumes that a placement can still land for 60 s after it was signed. This margin has not been measured.

Two identical actions on one blockhash have the same signature, and Gum refuses the second as a duplicate. The first still stands, so the worker keeps waiting for its outcome.
:::

::: details What was measured, and what was not
**Encoding and signing** cost 9 µs per request on an Apple Silicon laptop in a release build (`gum::live::checks::bench`).

**Account events** were compared with this page on 2026-12-24. For four minutes we recorded the public events of 12 active trading accounts: 42,605 placements, 42,357 cancels, 441 fills and 4,271 errors.

- Fills and the canceled remainder added up to the order's size in all 41,394 orders that ended with a cancel.
- No fill ID appeared twice.
- An immediate-or-cancel order gets a `Submit` event and then its fills, and a `Cancel` event for what is left.
- A market-wide cancel sends one `Cancel` event for each order it removes.
- The only errors were `OrderNotFound` and `PostOnlyOrderWouldMatch`.

**Real event streams were replayed** through the adapter's order state the same day: nine minutes of five accounts that trade SOL, with 11,883 orders and 563 fills. It could place every event, and the fills always caught up with the position that Gum pushed. Two details of the stream came out of this:

- A position update often arrives a few milliseconds before the fill that caused it. The adapter waits for the fill.
- Events can arrive out of order. For 10 orders the `Cancel` event came before the `Submit` event. The adapter accepts either order.

**Not verified:** any request sent by this adapter, the other reject reasons, recovery on a real connection, the expiry of an order at the end of its lifetime, and the 60 s margin.
:::

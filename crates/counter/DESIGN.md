# USDT linear perpetual counter

[中文](DESIGN.zh-CN.md) · [Margin arithmetic](margin/DESIGN.md) · [Private gateway](../push/private/DESIGN.md)

With `risk` enabled, see [isolated and cross margin](risk/DESIGN.md) and [cross-shard ADL](../adl/DESIGN.md). Account snapshots include `risk` and expose lock scopes only. Private transfer updates include settled price, quantity and PnL. The following describes base mode.

The matching engine sequences requests by contract. The counter owns each user in exactly one group, `user_id % shards`. The matching engine establishes execution facts. The counter admits orders, reserves collateral and applies those facts to the ledger.

## Venue decisions

The scope is a single USDT collateral pool, fixed 10x leverage and one signed net position per contract. Public protocol pages define business semantics. The linked client revisions pin the encoding and usage reviewed alongside them.

* Hyperliquid has optional 128-bit `cloid` values and separate order and fill subscriptions, including snapshot handling. Its perpetual order model informed request correlation. This ledger uses USDT. [Exchange](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint) [Subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) [Python types](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/utils/types.py) [Order construction](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/exchange.py)
* Bybit V5 separates acknowledgements, order changes and executions. Cancellation races can yield repeated Filled updates. `orderLinkId` correlates requests, `execQty` and `execFee` belong to individual fills and `cumExecQty` belongs to the order. [Create](https://bybit-exchange.github.io/docs/v5/order/create-order) [Amend](https://bybit-exchange.github.io/docs/v5/order/amend-order) [Orders](https://bybit-exchange.github.io/docs/v5/websocket/private/order) [Executions](https://bybit-exchange.github.io/docs/v5/websocket/private/execution) [pybit](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/unified_trading.py)
* OKX V5 SWAP uses signed net positions, `fillSz` for the last execution and `accFillSz` for cumulative size. `newSz` specifies the new total. A size at or below the executed quantity can finish the order as filled. [V5 trade and positions](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-amend-order) [Official SWAP client](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/cli/src/commands/swap.ts)
* Binance USDⓈ-M supports `reduceOnly` in one-way mode and scopes `newClientOrderId` uniqueness to open orders. Its amendment rule cancels the remainder if the new total is at or below the executed quantity. The matching engine here follows this cancellation outcome, retaining the old total and the actual fills. [Trade API](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade) [Python connector](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/api/trade_api.py)
* Leverage, collateral scope and mark affect maintenance and estimated liquidation levels. Funding has its own source and schedule. [Margin](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/margining) [Liquidations](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/liquidations) [Funding](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding) [Bybit positions](https://bybit-exchange.github.io/docs/v5/position) [Bybit ticker](https://bybit-exchange.github.io/docs/v5/market/tickers)

There is no product selector, hedge index, borrowing, expiry, variable leverage or currency routing. The ledger settles fees and realized PnL. Configure clearing for funding and delistings. Review recomputes the threshold using current positions and marks. An indicative liquidation price is not stored.

## Admission and reconciliation

Send one JSON object to the internal `POST /write` endpoint. Amounts are signed 64-bit micro-USDT. Quotes are integral USDT per BTC, sizes are unsigned counts of 0.001 BTC contracts and timestamps are Unix nanoseconds. Use a lossless JSON integer parser.

```json
{"user_id":42,"client_id":1,"action":{"Deposit":{"amount":10000000000}}}
```
```json
{"user_id":42,"client_id":2,"action":{"Place":{"contract_id":1,"side":"Bid","kind":{"Limit":"Gtc"},"price":60000,"qty":10,"reduce_only":false}}}
```

| Field | Source and use |
|---|---|
| `user_id` and `client_id` | Positive integers below 2⁶² and 2⁶³ respectively. A trusted caller supplies one per-user key for each deposit, placement, amendment or cancellation. Repeating an accepted key with the same action returns its original admission index and current receipt. Conflicts return 422. Failed admission consumes no key |
| `contract_id` and `order_id` | Positive `u32` market ID and server-issued `u64` order ID. The high 16 bits encode the shard, the low 48 bits a local serial. A matching market must have one source of order IDs. Amendments and cancellations reference an active order of the same user |
| `kind`, `price` and `side` | `Limit` takes Gtc, Ioc, Fok or PostOnly. `{"Market":100}` sets 100 bp of slippage from the opposite best quote, executes as IOC and requires an absolute limit. Bid specifies the maximum buy price and Ask the minimum sell price. Deviation from mark is capped at 20% |
| `qty` and `reduce_only` | A positive target total. Reductions must oppose the net position and fit after accounting for other reductions and outstanding amendments. Close before reversing. Each account has up to 500 active orders |
| `Amend` and `Cancel` | Amend takes `order_id, price, qty` for a resting order. Cancel takes `order_id`. Reserve the higher of old and proposed obligations until the outcome. A rejected post-only cross leaves the old order intact. Matching controls queue priority |
| `shard` and `log_index` | Zero-based `u16` shard and `u64` admission index. `GET /account/42?shard=0&min_index=20&timeout_ms=1500` waits for local application, capped at ten seconds, then returns 504 on timeout. Simple reads may lag. `consistent=true` requires the leader and ReadIndex |
| `receipt` | `delivery` distinguishes local completion, queued, sending, unknown, retryable, held and the matching RPC response. `Executed` reports the matching log index, last sequence, trade count and possible business rejection. `settled_seq` records which event resolved this request. Query with `client_id`. Retry a lost response or 503 with the same key and action |

`available` is free collateral. `frozen` is total order reservation. `positions` maps contracts to signed lots, basis and posted margin. Cumulative `fees` and `realized` are already reflected in the balance. Open orders reserve initial margin and taker fees at the bid limit or the hard ceiling for sells. All participants must obey that ceiling. Check outstanding net marked losses on admission and before first dispatch. Execution releases the consumed hold, posts actual margin or returns a proportional share and realizes PnL. A local system wallet receives the fee in the same result.

### Closing protection

Reviewed 2026-12-30. Hyperliquid isolates asset collateral. Bybit V5 estimates closing fees in USDT perpetual order costs. OKX V5 describes bankruptcy compensation. Binance USDⓈ-M conditions negative balance clearance. Clients verify reduceOnly and net direction. The following reservation and compensation rules are local decisions. [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/margining) · [SDK 8d8e554](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/exchange.py#L261-L295) · [Bybit](https://www.bybit.com/en/help-center/article/Order-Cost-USDT-Contract) · [pybit 6ca5c9a](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_v5_trade.py#L6-L27) · [OKX](https://www.okx.com/en-gb/help/iv-isolated-margin-mode) · [CLI 7abe885](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/cli/src/commands/swap.ts#L84-L111) · [Binance](https://www.binance.com/en/support/faq/detail/360033525271) · [SDK 4a34b44](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/api/trade_api.py#L1488-L1578)

For n absolute lots, direction d (+1 long, −1 short) and one lot of notional V at the limit or market protection price, bound proceeds below by floor(margin/n) + floor(−d × cost/n) + d × V − ceil(V × taker rate). Use the minimum sell price or maximum buy price. Separate floors and a fee per lot cover fragmented execution. Multiply any shortfall by remaining lots in i128 and reject overflow. Charge actual fees per fill.

Isolated closes require no wallet hold and must cover the fee from the position. Cross closes reserve at least the shortfall and retain the fee hold up to available cash. A covered exit remains possible with zero free cash. Reserve reducible size once, check old and amended terms separately and retain the larger hold. Check competing additions at their worst entry price, isolated margin removal and triggered closes. Recheck before known first dispatch. Reconcile uncertain delivery by the original request.

Always apply confirmed executions. Funding or a legacy order can leave an isolated deficit. Carry losses beyond released margin against the remaining leg, then protect the wallet on final close. Cross cash is covered only once no cross position or order remains. With risk enabled the insurance notice, fee, fund debit and uncovered deficit share the ledger commit. Preserve reserved capital and use later fund income to repay deficits first. Existing snapshots, reservations and cursors need no new persisted fields. Already settled history is unchanged.

`filled` is cumulative. `fills` records contract sequence, timestamp, maker role, price, size, fee and realized PnL per execution. The terminal outcome is filled, canceled, rejected or confirmed unsent. Remaining quantity is derived. An order keeps the `client_id` of its placement or triggering stop. System orders have none. `updated_ns` takes the matching event time, or the leader's clock without one. It matches Hyperliquid `statusTimestamp`, Bybit `updatedTime`, OKX `uTime` and Binance `T`. Account `version` advances on visible mutations and `last_log` guards risk proposals. The internal account view includes recovery state. Only the private gateway exposes a customer snapshot.

## Result replication

Each group has one bounded sequential writer. After ReadIndex it evaluates up to 64 inputs against one applied base and a sparse overlay. Earlier reservations, reduction limits and identifiers are visible within the batch. Client writes validate before publishing changes. Internal operations with multiple mutations restore the previous overlay on error. OpenRaft checks both the committed leader ID and the expected last LogId. A leadership change or intervening entry invalidates stale work. One batch is outstanding per group. A successful response requires majority commit and local application.

`Changes` carries touched accounts, request digests, delivery receipts, report cursors and actual prices by contract, terminal orders, watermarks, review records and ordered notices. Apply replaces values, refreshes a derived pending index and signals local subscribers. Replay uses no clock, external I/O or trial calculation. Notices preserve intermediate account versions even when several inputs touch the same user.

Placement, amendment, cancellation, confirmed non-delivery and matching reports share a single order update. Recompute the hold, store either the active or terminal order and issue the notice. A pending amendment reserves the greater of the old and proposed amounts. Each shard applies its local sides directly to the trial overlay and advances the contract cursor last. A failure on either side rolls back the entire report input including fees, receipts, terminal rows and notices. Earlier successful inputs in the same trial survive. This boundary covers one report chunk on one shard. Cursor-based replay handles interruptions between chunks or shards.

* `ContractAdmin.GetContract` supplies revision, trading window and report fence. `Prices.Watch` checks increasing `(epoch, seq)`, nondecreasing time, TTL, quality, positive index and mark and at least two valid sources. Opening an empty synchronized book requires a live external index. Stream loss, degradation and expiry suspend price-dependent actions. Deposits, cancellations and settlement continue. Trading uses execution prices. Price ticks alone never enter Raft. Decisions record actual quotes, parameters, listing and time.
* `pending` retains the exact command and request key. A proposed amendment carries its candidate terms. `retiring` keeps an outstanding amendment while canceling. A committed claim increments the attempt number and records dispatch time before the relay calls `OrderEntry.Submit`. Late RPC replies are fenced by attempt. An ambiguous outcome keeps the hold. Reconcile against a later contract fence and wait for the report cursor before replaying the original placement or cancellation bytes. Duplicate or stale rejections cannot release a live order. An uncertain amendment cannot be resent automatically. The original can be canceled. Unprovable outcomes remain pending for reconciliation. Local unsent codes −1, −2 and −3 mean frozen, canceled and delisted before dispatch.
* Bind one [`counter-settle`](settlement/main.rs) to a single-partition topic, consumer group and `shard` per counter. Orders, fills and funding instructions share the contract sequence. Check this shard's cursors for the whole record and submit chunks of up to 128 events. Each shard advances every contract cursor and updates only its users. Commit its own next offset synchronously after Raft accepts the record. Replays skip committed sequences. Gaps stop consumption. Transient failures have bounded retries, then a supervisor must restart the process. Omitting `shard` supports legacy broadcast of ordinary reports and stops at the first funding instruction without committing its offset.
* `hot` is the replicated outbox for [terminal order history](#terminal-order-history). A separate service consumes Kafka records. Raft confirms a contiguous database prefix before eviction.
* OpenRaft uses segmented raft-log storage and separate heartbeat connections. Each group persists identity, votes, entries and the commit fence. Snapshots include membership, LogId, identity and state. SHA-256, temporary file sync, atomic rename and directory sync protect publication. Learners build snapshots and refresh them after applying a newer membership, even on an idle shard. Voters retry publishing an adopted image until Raft reports its position. Voters validate checksum, membership, applied position and the local WAL LogId before durable adoption and purge. With no learners configured, nodes build locally. If all configured learners stop, trading continues and the WAL grows. Recovery installs the image and replays the committed suffix. A missing required image stops startup.
* Topology is fixed. Every node hosts all groups. Changing members, shard count, ceilings or persistent layout requires migration. Snapshots are in-memory transfers. Raft HTTP requests are bounded at 256 MiB. The ledger replaces whole touched accounts. Accepted-key receipts and audit records have no compaction policy. Monitor memory, WAL, snapshot sizes and archive capacity. Kafka topic and client message limits apply separately.

The WAL and Raft transport encode MessagePack fields by position. Admission terms store version, price, listing, acceptance time and optional rates in that order. Older records without trailing rates retain the original fixed fees. Append only defaultable fields. Named snapshots alone cannot establish log compatibility. Data written with a different field order requires separate migration.

## Terminal order history

The counter retains terminal orders until it confirms archival. Trusted callers page through `GET /history/{user}` on the counter leader, which combines hot and archived orders. See [history storage, reads and recovery](../history/DESIGN.md).

## Risk integration

Use `counter-margin` for pure arithmetic. Subscribe to `Machine.updates` before reading a learner's ledger and applied position under one lock. Skip earlier notices and follow successive positions, reloading touched accounts. Blank entries advance position. Reload after a snapshot, broadcast lag or gap. `GET /mirror/{shard}` exposes learner accounts, receipts, reviews, prices, cursors, term and position to trusted scanners.

Both the mirror and `POST /review/{shard}` require `x-control-token` and are disabled without it. `key` deduplicates a proposal per shard. `replica, term, applied` fence the learner. `user_id, version, params` select an account and parameter version. `marks` specifies each relevant contract's price version. `scope` zero selects the cross pool, otherwise a single contract. `round, step, freeze` control locking and release. The leader recomputes equity, maintenance, exit fees, opening holds and tiers. Freeze blocks placements and amendments and queues cancellations. Sent orders await actual reports. Top-ups remain possible. Release requires completed orders and a safe recheck.

System wallets and internal request IDs have separate ranges. `system_user(shard,shards,0)` receives fees. Risk writes enter the same `Group::submit`, `Draft` and result replay. User cancellation and amendment cannot change protected IOC orders. Scanner policy, liquidation rounds, takeover, insurance and ADL are separate risk responsibilities.

## Funding and delisting

Reviewed on 2026-12-30 for linear perpetual net positions against the four SDK default branches. The matching instruction, shard delivery, ADL receipts and rounding rules are local design decisions. Linked client revisions establish field encoding and calls. Venue rules and individual announcements determine payment and settlement terms.

* Hyperliquid [funding](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding) · [delisting](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/delisting) · [Python SDK](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/info.py#L402-L451) Hourly payments use oracle notional. Borrow the premium and interest dampener and distinguish rates from user cash flows. Validator-operated markets use a one-hour spot oracle TWAP before removal.
* Bybit V5 linear [funding](https://www.bybit.com/en/help-center/article/Funding-fee-calculation) · [delisting](https://www.bybit.com/common-static/compliance/legal/BYBIT/d523ae8416d8b24d90ac66e1f1de5bd3.pdf#page=9) · [pybit](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_v5_market.py#L154) USDT contracts use mark notional and available cash first. Map [history](https://bybit-exchange.github.io/docs/v5/market/history-fund-rate) fields `fundingRate` and `fundingRateTimestamp` and instrument `fundingInterval` in minutes. Contract rules use a preceding 30-minute index average unless the announcement overrides it.
* OKX V5 SWAP [funding](https://www.okx.com/help/perps-funding-fee-mechanism) · [delisting](https://www.okx.com/en-gb/help/okx-to-delist-perpetual-futures) · [Agent Trade Kit](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/core/src/tools/market.ts#L283-L337) Mark notional with isolated margin or cross equity. [History](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-funding-rate-history) distinguishes `realizedRate` at `fundingTime`. The linked notice cancels orders, averages an hour of index prices and waives settlement charges and coincident funding.
* Binance USDⓈ-M [funding](https://www.binance.com/en-AE/support/faq/detail/360033525031) · [delisting](https://www.binance.com/en/support/announcement/detail/1d2b6970facd470dbba6a674e1595bd4) · [Python connector](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/models/get_funding_rate_history_response_inner.py) Map `fundingRate`, `fundingTime`, `markPrice` and `fundingIntervalHours`. The linked notice settles residual positions before removal and specifies no universal index window.

**Interval references**. Rechecked the linked official client revisions on 2026-12-30. [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals) exposes `nextFundingTime` and pays one eighth of the eight-hour rate each hour. [Bybit V5](https://bybit-exchange.github.io/docs/v5/market/instrument) gives per-symbol `fundingInterval` in minutes. [pybit](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_v5_market.py#L99-L173) queries instruments, tickers and history separately. The Bybit fee article dated 2026-05-12 allows frequency changes. [OKX V5](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-funding-rate) provides `fundingTime` and `nextFundingTime`. Its 2026-10-28 mechanism describes dynamic 1, 2, 4 and 8 hour intervals. [Binance](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data#get-funding-rate-info) and its [Python model](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/models/get_funding_rate_info_response_inner.py#L42-L43) report adjusted `fundingIntervalHours`. Section 8 of the fee article discusses subsequent periods. Venues differ on normalization and automatic changes. Locally, manual edits use whole seconds per contract with unchanged per-period interest and cap. The cutover, revision checks and recovery rules are local choices.

**Activation**. Merge this example into every counter node. Replace the example first payment at 2027-01-01 00:00 UTC with a future Unix nanosecond timestamp after existing fills and a full period of price history. An empty `funding` map enables delisting alone. Omitting `clearing` preserves legacy behavior. Use the raw price topic, broker addresses and partition count of the price publisher. The operator sets interest and caps per contract and period.

```json
{
  "clearing": {
    "brokers": "127.0.0.1:9092",
    "topic": "perp-prices",
    "partitions": 1,
    "delist_window_secs": 3600,
    "funding": {
      "1": {
        "first_ns": 1798761600000000000,
        "interval_secs": 28800,
        "interest_ppm": 100,
        "cap_ppm": 750
      }
    }
  }
}
```

Pause writes, drain the relay and all reports, finish existing periods on every shard and back up. Upgrade all matching replicas, price publishers, event readers and counters. Create all dedicated topics, configure matching `kafka.counter_topics` and start a consumer per shard before enabling funding. Supply the same terms as above in `ListContract.rules.funding`. For a migrated schedule set the matching first time to the counter's next unpaid future period. Never switch during a pending legacy period. Previously forwarded remainders are already accounted for. Preserve ledger identity and price history. Each shard pins the initial policy in `clearing.meta`. Static configuration changes and downgrades require migration. Recover old terminal snapshots missing the stop and cancellation boundary from original logs.

**Online changes**. Upgrade all matching replicas, event codecs, counters and scanners before the first edit. Older data with missing optional fields retains the original schedule. A direct rollback is unsafe after writing the new log variant or activating a changed interval. Subsequent edits through matching [ContractAdmin](../admin/DESIGN.md#online-interval-changes) need no restart. Preserve the initial counter configuration and `clearing.meta`. Retain enough history for the new window.

Validate each instruction against the initial cut or the last settled T plus the current interval. `Funding.interval_secs` describes the closing window. Only a transition carries `next_interval_secs`. Price the closing period with its old interval and retain its committed instruction while waiting for history or an ADL receipt. Update `clearing[contract_id].interval_secs` in the same log entry as the cash flows. An absent field uses the initial interval. Derive the next due time and sampling window from T and the new interval. A lagging shard replays the same events in order. Never overwrite a historical window with today's matching state. Remainders carry across changes.

**Pricing and amounts**. Read fixed-cadence observations in `[T - window, T)`. Deduplicate by epoch and sequence and verify predecessor, term changes and monotonic time. Require a preceding record before the window or the original first record with a zero predecessor. Require the first record for the contract at or after T to close the window. Require two valid sources and positive index. Funding also requires Live, a positive mark and premium. Gaps between usable samples and at both edges must be shorter than TTL. Sequence holes, conflicts, insufficient history and invalid fixings stop processing. Retain history for the longest window plus outage and replay time. Keep publishing through T. Restore verifiable history before retrying unacknowledged reports. Current prices cannot replace historical evidence.

* Funding starts at `first_ns` and repeats every `interval_secs` seconds. Truncate the arithmetic mean P of valid `premium_ppm` values toward zero. The signed rate in ppm per period is `R = clamp(P + clamp(interest_ppm - P, -500, 500), -cap_ppm, cap_ppm)`. Use the last valid pre-T mark. Longs pay shorts for positive rates. At 0.001 BTC per lot, transfer `-signed_lots × mark × R / 1000` micro-USDT. In ascending user order within the shard, compute the i128 numerator for cumulative signed lots plus the local opening remainder. Round each cumulative value to the nearest micro-USDT with ties toward zero. Credit each account the difference between successive rounded values. Reject overflow. Apply cash to the cross wallet, isolated margin or the shard insurance fund for system positions. Risk observes the new account version.
* Average valid index samples over `delist_window_secs` seconds and round to the nearest quote unit, ties up. Settle older funding periods first and skip coincident funding. No matching trade, commission or public print is generated. Apply cancellation reports and retire unsent placements. Close residual lots against their cost basis, release margin, clear relevant stops, locks and ADL levels and preserve other markets. Post system PnL to local insurance. With risk enabled, cover an isolated shortfall or negative cash after the final cross exposure closes from unreserved insurance. Record uncovered losses in `results.deficit`, offset them with future fund receipts and deduct outstanding debt on consolidation.

Each shard keeps its own residual in thousandths of a micro-USDT. For the same instruction, reconcile `funding.lots` (net lots including system positions) and `funding.amount` (sum of credits in micro-USDT) using the committed balances.

```text
1000 × amount + remainder − opening_remainder = −lots × price × rate_ppm
```

Carry `remainder` in [−500,500] to the next period on this shard and contract. Retain it at delisting. Compare shards at the same T, sequence, price version and rate. Net lots must sum to zero. Credits plus the change in residual balances must sum to zero. Split positions can leave one or more whole micro-USDT of difference across integer postings in a single period. Residual balances account for the difference without transfers between shards or insurance adjustments. Keep `funding settled` logs for reconciliation across periods, deduplicating by shard, contract and T.

**Consistency**. Only a matching `Funding` event creates a pending payment. Validate its contract sequence, period T, interval, interest and cap. Apply all earlier fills and persist the instruction and pending state together. Later reports in the same batch also wait for this shard to finish. Block new exposure when due, including on missing instructions or price gaps. Each shard prices independently using the same immutable history. Delisting waits for the local cursor to reach `delisted_seq`. Accounts, notices, residuals and completed progress share a single Raft change per shard within the 256 MiB transport limit.

A source with an `InFlight` ADL task on the contract waits for its own receipt. The target returns any existing receipt first. A new delivery in a different period, at a due cut or after delisting commits zero execution. The source closes exactly the acknowledged quantity before funding the remaining system position. The target can settle earlier. Redelivery, elections and restarts use the committed outcome. See [ADL recovery](../adl/DESIGN.md#recovery-contract).

Read `clearing[contract_id]` from `GET /status/{shard}?consistent=true`. `pending` identifies a waiting boundary. `last` holds the latest time, matching sequence, delisting flag, price, optional realized rate and final sample version. `remainder` is signed thousandths of a micro-USDT. Private account `funding` is cumulative net receipts. A `funding` change contains `time_ns, price, rate_ppm, funding_delta`. A `delist` close carries `time_ns, side, qty, price, pnl` and optional `insurance` coverage. Both use the existing account version and push sequence without synthetic order IDs.

## Deployment

Keep counter, matching, archive, settlement and peer ports on a trusted network with restricted callers and protected transport. Bind identity, authorize operations and rate-limit at ingress. Only the funding service should be able to deposit. The topology fingerprint detects misrouting. Supply private credentials through protected local configuration files. Replace the placeholders before starting.

```sh
cargo build --release --locked -p counter-server -p private-gateway --bins
target/release/counter-archive archive.json
target/release/counter-server node-2.json
target/release/counter-server node-3.json
target/release/counter-server node-4.json
target/release/counter-server node-5.json
target/release/counter-server node-1.json --bootstrap
target/release/counter-settle settlement-0.json
target/release/counter-settle settlement-1.json
target/release/private-gateway gateway.json
```

Run each command under its own supervisor. Set each node's `node` and `dir` separately. Bootstrap a single voter once. Omit the flag on recovery. `GET /status/{shard}?consistent=true` locates a writable leader. Omit the query to inspect local progress.

**node-1.json**

```json
{
  "cluster": "perp-a", "node": 1, "dir": "data/node-1",
  "peers": {"1":"127.0.0.1:8401","2":"127.0.0.1:8402","3":"127.0.0.1:8403","4":"127.0.0.1:8404","5":"127.0.0.1:8407"},
  "voters": [1,2,3], "shards": 2, "contracts": {"1":70000},
  "admin": ["http://127.0.0.1:7003"], "orders": ["http://127.0.0.1:7001"],
  "prices": ["http://127.0.0.1:8510","http://127.0.0.1:8511"], "ttl_ms": 1500,
  "archive": "http://127.0.0.1:8405", "snapshot_logs": 10000,
  "archive_kafka": {"topic":"perp-a-terminals","client":{"bootstrap.servers":"127.0.0.1:9092"}},
  "upstream_token": "<gateway-secret>", "control_token": "<review-secret>"
}
```

**archive.json**

```json
{
  "bind":"127.0.0.1:8405","db":"perp-a.sqlite","cluster":"perp-a","shards":2,
  "topic":"perp-a-terminals",
  "client":{"bootstrap.servers":"127.0.0.1:9092","group.id":"perp-a-archive"}
}
```

**settlement-0.json**

Set `counter_topics = ["counter-0", "counter-1"]` in the matching `[kafka]` section alongside `topic = "match-events"`.

```json
{"peers":["127.0.0.1:8401","127.0.0.1:8402","127.0.0.1:8403"],"shards":2,"shard":0,"topic":"counter-0","client":{"bootstrap.servers":"127.0.0.1:9092","group.id":"perp-a-settlement-0"}}
```

For `settlement-1.json` use `shard` 1, topic `counter-1` and group `perp-a-settlement-1`. Create all topics before use. Keep partition zero and enough retention for recovery. List the contract through matching administration and verify usable prices before accepting orders. The gateway configuration is in its [design](../push/private/DESIGN.md).

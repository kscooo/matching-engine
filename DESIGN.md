# Perpetual exchange design

[简体中文](./DESIGN.zh-CN.md) · [Deployment](./README.md)

## Source layout

The three core domains under `crates/` are the counter, matching and market data. Use the package names in `Cargo.toml` for `cargo build -p`. One package can provide multiple independently deployed binaries.

| Directory | Responsibility | Binaries |
|---|---|---|
| [counter/](crates/counter/DESIGN.md) | Accounts, orders and positions. `margin/` computes margin, `risk/` makes liquidation decisions and `settlement/` starts fill settlement. The counter applies funding and delisting settlements | `counter-server`, `counter-settle` |
| [matching/](crates/matching/) | `core/` maintains order books, `raft/` handles replication and recovery, and `protocol/` defines gRPC interfaces and report encoding shared with the counter and market data | `match-server` |
| [market/](crates/market/DESIGN.md) | The root package `market-core` shares aggregation rules. `depth/` rebuilds books and serves live queries, `kline/` persists minute bars, `price/` calculates the index and mark, and `price/protocol/` defines the price feed | `market-service`, `bar-writer`, `price-service` |
| [push/](crates/push/DESIGN.md) | `public/` distributes market data by contract. `private/` delivers counter updates by authenticated user | `public-gateway`, `private-gateway` |
| [history/](crates/history/DESIGN.md) | Archive terminal orders and their fills, serve history and report the archive watermark | `counter-archive` |
| [admin/](crates/admin/DESIGN.md) | Document how to list, reschedule and delist contracts | External operator |
| [adl/](crates/adl/DESIGN.md) | Select candidates across shards by contract and deliver tasks and receipts. The counter updates the ledger | `adl-service` |

The [counter manifest](crates/counter/Cargo.toml) declares [settlement](crates/counter/settlement/main.rs) and [history](crates/history/main.rs) as separate binary targets. `cargo build --locked -p counter-server --bins` builds the counter, settlement and history service together.

## USDT linear perpetual flow

The [counter](crates/counter/DESIGN.md) owns admission, holds and settlement by user shard. Voters and [risk scanners](crates/counter/risk/DESIGN.md) share [margin arithmetic](crates/counter/margin/DESIGN.md) and subscribe independently to the [price stream](crates/market/price/protocol/DESIGN.md). The [publisher](crates/market/price/DESIGN.md) derives a mark from the spot index and local book. Insufficient prices suspend new exposure and liquidation triggers while committed executions continue to settle.

The [market service](crates/market/depth/DESIGN.md) recovers snapshots and updates from learners. Live queries and the [asynchronous writer](crates/market/kline/DESIGN.md) use the same [aggregation rules](crates/market/DESIGN.md). The [public gateway](crates/push/public/DESIGN.md) distributes market data. The [private gateway](crates/push/private/DESIGN.md) routes account changes by authenticated user. Takeover and [ADL](crates/adl/DESIGN.md) are ledger transfers and produce no public trades.

Settlement and ADL consumers disable automatic topic creation, offset storage and commits. [adl-service](crates/adl/DESIGN.md#deployment) serves rankings and subscribes to the shared delivery group once partition leaders are visible. Settlement retries unknown topics or partitions for up to 30 seconds. Other settlement receive errors propagate immediately. A settlement group may join before its only partition is visible and receive an empty assignment without an error. By default the settlement consumer refreshes topic metadata every second so it can take that partition once available. An explicit `topic.metadata.refresh.interval.ms` takes precedence. Commits follow business completion. Shard indexes, execution sequences, book updates, publisher epochs and Kafka offsets each have their own scope.

On an empty local assignment the settlement process inspects its group every two seconds. If the coordinator reports one member in a stable group and the assignment is still empty, the process leaves and subscribes again. This repairs an empty assignment made while brokers disagreed about the new partition. A standby in a multi-member group does not trigger this repair. Permit group description for recovery. If inspection fails, the consumer logs the error and continues polling. This operation never advances an offset.

## Architecture and replication

```mermaid
flowchart LR
    A[External administration] -->|ContractAdmin| V["3 voters, 1 leader"]
    A -->|Schedule| G[Counter] -->|Submit| V
    A -->|Schedule| D[Market data service]
    V -->|Leader sends reports| Q[(Kafka / Redpanda)]
    Q -->|Settlement| G
    G -->|Account changes| I[Private gateway]
    G -->|Terminal orders via Kafka| H[History service]
    D -->|Depth, trades and candles| P[Public gateway]
    X[Price service] -->|Index and mark| P
    V -->|Log| S[Snapshot learner] -->|Snapshot| B[(S3)] -->|Restore| V
    V -->|Log| M[Market data learner] -->|gRPC| D
    M -->|gRPC| U[Market maker]
```

Contracts in a group share a queue, log, delivery watermark and snapshot. Each has its own book, order IDs and sequences. Group IDs are unique. Contract ranges are disjoint and fixed. Editing configuration cannot change an existing voter set.

The leader replicates commands and time. Every replica applies them in commit order. Matching uses no local clock, local configuration, floating point or hash iteration order. Events and market data share a batch timestamp that never goes backwards per contract. Sequence numbers break ties. Synchronize voter clocks. Neither learner role votes or can become a voter.

## Order entry

The entry point authenticates and authorizes callers. The counter handles balances, positions, `reduce_only` and unique order IDs per contract. Any hosting node accepts [Submit](./crates/matching/protocol/proto/order_entry.proto) and forwards to the leader. Each stream preserves submission order per contract. Failover may interrupt or reorder execution. Match one reply per request by `request_id`, with up to 8,192 outstanding.

Restrict the order stream to trusted counters. The counter verifies direction and remaining reducible lots and sends `reduce_only` in field 8 on limit and market orders and field 5 on amendments. Matching uses the flag only to waive minimum notional and lower minimum quantity to one step. Amendments inherit the original flag. Legacy commands default to false. Upgrade all matching replicas before enabling new counters so log application remains deterministic. See the [counter](crates/counter/DESIGN.md#opening-checks-and-reduce-only-orders).

The default group queue holds 8,192 commands. Each batch writes one entry per contract. New orders and amends expire after five seconds in the queue. The engine never retries an order automatically.

| Reply | Counter action |
|---|---|
| `Executed` | Applied. A nonzero `reject_reason` means business rejection |
| `OUTCOME_UNKNOWN` or lost reply | Reconcile reports by contract and order ID through the known `last_seq`. Retry unchanged only if still needed |
| `NO_LEADER`, `BUSY`, `QUEUE_TIMEOUT`, `DOWNSTREAM_LAGGING` | Unexecuted. Retry unchanged later |
| `CONTRACT_NOT_LISTED` | Check the trading window, routing and replica lag |
| `INVALID_REQUEST`, `FUTURE_TIMESTAMP` | Fix the request or clock. Unix nanoseconds may lead by at most five seconds |

Orders over ten minutes behind the latest contract minute get `StaleOrder`. IDs on the book or seen in the recent ten-minute window get `DuplicateOrderId`. Rejected orders can consume IDs. Neither error establishes the original outcome.

### Linear perpetual orders

For USDT linear perpetuals, the account service owns client order references, position checks, fees and settlement. The matching protocol uses integer price and quantity units per contract. The contract specification supplies the quote scale and lot multiplier. The order stream pairs replies by `request_id`. A forwarding link keeps this ID once, as the key of its pending requests. It tracks whether a request may have left the link so a disconnect can distinguish an unknown outcome from a request that never went out.

Client reference rules differ across [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint), [Bybit](https://bybit-exchange.github.io/docs/v5/order/create-order), [OKX](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order) and [Binance](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade). Keep those references separate from the engine order ID and the stream request ID. Market protection takes the best opposing quote as its reference and bounds the IOC with the tighter protection price. An [OKX-style total quantity](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-amend-order) includes prior fills. Our book keeps queue priority on a same-price reduction. A rejected amendment leaves the original order live.

## Listing and delisting

[Contract administration](crates/admin/DESIGN.md) coordinates contract IDs and schedules. Matching enforces the trading window and cancels resting orders at expiry. The counter waits for the final cancellation report before closing residual positions. Matching initiates funding per contract. Shards post independently. Administrators can [change the interval online](crates/admin/DESIGN.md#online-interval-changes).

## Order book

Price levels use FIFO with O(1) cancellation. Prices use `i64`, quantities `u64` and intermediates `u128`. Set [ContractRules](./crates/matching/core/src/types.rs) when listing.

- Market orders use IOC. Apply slippage to the best opposite price, round buys down and sells up to the tick, then take the stricter of that and `price_limit`. Reject an empty opposite side.
- Self-trades cancel the maker and continue. FOK checks up to 1,000 makers by default. Own orders count toward the cap but provide no liquidity. The default limit of 500 resting orders per user spans both sides and allows overrides. At the cap, taking and amending still work. A partially filled GTC cancels its remainder.
- Amend quantity includes fills. At or below filled quantity, cancel the remainder. Same-price reductions retain priority. A price change or increase rejoins at the tail and may trade. Reject a crossing PostOnly. Rejection keeps the original. Emit `OrderAmended` before trades. A delayed amend can overwrite a newer one.

## Delivery and market data

Leaders deliver identical ordered [events](./crates/matching/protocol/proto/events.proto) at least once to partition 0 of `kafka.topic` and each name in `kafka.counter_topics`, listed by shard number. Use distinct names. The relay watermark requires broker acknowledgements for every copy. It has no dependency on consumer offsets or account settlement. Partial publication can replay copies that already arrived. Use `match_api::EventBatch::decode`, deduplicate by contract and `seq`, stop and alert on gaps. Limit messages to 900,000 bytes and five in flight per group. Confirm the first alone. On failure restart the session from the contiguous confirmed watermark. At 1 GiB pending, reject new orders and amends but allow cancellation. At 2 GiB pause application.

Use at least three replicas, `min.insync.replicas=2`, no compaction, unclean elections or Redpanda write caching. Producers enforce idempotence, `enable.gapless.guarantee=true` and `message.timeout.ms=0`.

Use a nonleader for [market data](./crates/matching/protocol/proto/market_data.proto). The leader returns `UNAVAILABLE`. Call `Subscribe` before `GetDepth` and discard deltas already in the depth snapshot. Replace each level with its absolute quantity and order count. Zero orders remove a level. Internal `SubscribeFills` sends a cursor, then fills with both parties’ IDs. Recover gaps from MQ.

The server ends subscriptions with `ABORTED` on snapshot installation, promotion to leader, shutdown or a full backlog (default 65,536 items). Resubscribe and realign after any gap or disconnect. Losing contact with the leader may leave streams open, so monitor lag. Market makers can use a dedicated market data learner to avoid snapshot pauses.

## Upgrades and replay

Upgrade followers first. Use [GetVersions](./crates/matching/protocol/proto/upgrade.proto) to check all members and equal version ceilings. `ActivateAllGroups` commits independently per group and supports retries. Only V1 is active today. Downgrades are forbidden. Snapshots record the version and activation index. Retire rules only after the rollback window and once every group can recover entirely from post-activation snapshots and WAL.

New versions must read existing [snapshots](./crates/matching/raft/src/storage/snapshot.rs). The MessagePack body uses field names. Add fields with `Option` or `#[serde(default)]`. The `bincode` header is positional. Layout changes require a decoder for the old format.

### Readiness during a rollout

`GET /ready` checks all local groups concurrently within one second. The leader confirms a quorum via ReadIndex. Local flush and apply must reach that position. Term, vote, leader and committed role must agree. Nonleaders need replication contact within one second. Success returns 200. Empty, stopped, timed-out or failing nodes return 503.

### Snapshots and restart

Only the Snapshot Learner builds snapshots. With new entries, 128 MiB of WAL or five minutes triggers a freeze of books, schedules and pending reports. Verify by decoding before persistence. Use conditional ETag writes to S3 at `<prefix>/market-<group_id>.snapshot`. Give each cluster a dedicated prefix. Other nodes need read and bucket listing permissions. They poll every five seconds and persist after checking checksum, group, log and membership. Trading continues through S3 outages.

Hold the WAL directory lock from recovery through shutdown. Repair incomplete tail records, rewrite and sync retained segments, sync the directory and finish prior cleanup. Fail startup on error. Replay WAL after the local snapshot. If purged history requires a missing or damaged snapshot, try a matching S3 copy, otherwise resync from a healthy replica. The leader can send snapshots at runtime. Review the five-second install timeout for large books.

### WAL cleanup

Watch local durable snapshots. Disable automatic post-build purge and trigger `purge_log` manually, retaining the last 100 covered entries by default. OpenRaft still handles necessary purges on installation and startup. In-flight replication can defer purge.

Group closed 128 MiB segments in pairs. Wait for `purged` at each boundary, then allow 50 ms for orders between batches. One snapshot drains an idle backlog. The flush worker persists the purge record, removes files and syncs the directory. Wait for completion beyond the early flush callback and stop the group on error.

Monitor [group metrics](./crates/matching/raft/src/metrics.rs), watermark lag, WAL growth, free space and recovery points. If a batch still stalls orders on the target volume, evaluate a separate deletion worker in `chunked-wal`. Preserve restart cleanup, lock lifetime and failure reporting.

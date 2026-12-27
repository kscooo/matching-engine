# Design

English | [简体中文](./DESIGN.zh-CN.md)

## 1. Architecture

```mermaid
flowchart LR
    G["Gateway"] -->|orders over gRPC, any node| V["3 voters<br>one of them leads"]
    A["Listing service"] -->|ContractAdmin| V
    A -->|trading window| G
    A -->|trading window| D["Market data service"]
    V -->|leader delivers events| MQ[("Kafka / Redpanda")]
    V -->|log| S["Snapshot Learner"] -->|snapshots| S3[("S3")] --> V
    V -->|log| M["Market Data Learner"] -->|market data over gRPC| D
    M -->|market data over gRPC| U["Internal market makers"]
```

- **Replication**　The log records input commands only. Every replica matches them in the same order after commit and must reach the same result. Matching therefore never reads the local clock, uses floating point, iterates over a hash map or depends on local configuration. Replicas must use the same matching rules at the same log index.
- **Raft group**　Carries one or more contracts. They share the queue, log, watermark and snapshots, but each has its own order book, numbering and order ID space.
- **Learners**　The Snapshot Learner builds snapshots, the Market Data Learner pushes market data. They do not vote and cannot become voters. They can share machines with voters, so three machines are enough.
- **Gateway**　Issues `order_id` and owns authentication, funds, positions and `reduce_only`. The engine enforces trading windows, matches orders and delivers events.
- **Network**　Nodes also talk to each other over gRPC. All ports are plaintext without authentication, so deploy only in an isolated network.

### Order entry

The `OrderEntry` service is in [order_entry.proto](./crates/match-api/proto/order_entry.proto). The gateway only fills in `contract_id` and connects to any node that hosts the contract. A node that does not lead forwards the request.

`Submit` is a bidirectional stream. Requests for one contract on one stream run in the order they were sent. Every request gets exactly one reply, possibly out of order and matched by `request_id`. A stream with 8,192 unanswered requests is no longer read. During a failover only some of the requests already sent may run, and their order is no longer guaranteed.

| Reply | Executed | What the gateway does |
|---|---|---|
| `Executed` | Yes | A nonzero `reject_reason` means a business rule refused it |
| `OUTCOME_UNKNOWN`, or no reply when the stream breaks | **Not certain** | Follow [when the outcome is unknown](#order-time-and-deduplication) |
| `NO_LEADER`, `BUSY`, `QUEUE_TIMEOUT`, `DOWNSTREAM_LAGGING` | No | Send it again unchanged later |
| `CONTRACT_NOT_LISTED` | No | Unknown contract, outside trading hours, delisted, or this node has yet to catch up |
| `INVALID_REQUEST`, `FUTURE_TIMESTAMP` | No | Fix it first |

Each group has one bounded queue of 8,192 commands by default, and a full queue returns `BUSY`. Every round takes the queued commands and writes one log entry per contract. New orders and amends queued for more than 5 s return `QUEUE_TIMEOUT`, cancels are exempt. The engine never retries by itself, which would reorder the commands of a user.

### Listing and delisting

The listing service distributes the plan from the admin console to matching, the gateway and market data independently. Matching serves [ContractAdmin](./crates/match-api/proto/contract_admin.proto) on `admin_addr`. The order port only serves `Submit`. Any node hosting the ID range can forward an admin request to the leader. Keep the Raft port private to the cluster since it also accepts forwarded requests. A successful write confirms that this Raft group has committed and applied the change. Other services acknowledge separately.

- **Schedule**　`ListContract` assigns the ID to its `contract_range`. The rules carry `open_at_ns` and `close_at_ns` in Unix nanoseconds. A zero or past opening time opens immediately. Otherwise the contract is `PENDING` and subscribers can follow the empty book. The closing time is optional and must be later than both opening and the current time. Repeating the same request preserves the book.
- **Reschedule**　Send `ListContract` again with the new times and the `revision` from `GetContract` as `expected_revision`. The opening time is fixed once trading starts, and an expired contract cannot be extended. A stale revision or any other rule change returns `ALREADY_EXISTS`.
- **Order admission**　Trading uses `[open_at_ns, close_at_ns)`. The leader checks its own clock when it forms a batch and answers `CONTRACT_NOT_LISTED` outside the window, so opening needs no log entry. The batch time is replicated and every replica rechecks it. Commands outside the window get `ContractNotOpen`. Synchronize voter clocks.
- **Scheduled delisting**　The leader checks every 100 ms and writes a delisting entry once the time has passed, even when there are no orders. The entry has no effect if the contract was rescheduled first. Schedules recover from snapshots and the WAL, and a missed delisting runs after a restart or failover.
- **Emergency stop**　`DelistContract` takes effect at once on a pending or trading contract. Both kinds of delisting cancel every resting order with reason `ContractDelisted`. Consuming through the `last_seq` read in status `DELISTED` confirms an empty book. Other contracts in the group wait for cancellation, about 0.1 s for a million orders. To relaunch or change rules, the listing service assigns a fresh ID so late orders cannot trade in the new book.
- **Ranges are fixed**　Group IDs must be unique and ranges must not overlap. A node refuses to start when the range of an existing group has changed, so leave enough room from the start.

### Delivery

Delivery is **at least once**, and consumers deduplicate. All contracts go to partition 0 of one topic, which the gateway and the candle service each consume. Every replica keeps unconfirmed events, but only the leader sends them.

- **Consuming**　Decode with `match_api::EventBatch::decode`, see [events.proto](./crates/match-api/proto/events.proto). Keep the largest `seq` per contract and skip anything not larger. `seq` is contiguous, and a gap means lost messages, so stop consuming and raise an alert.
- **Merging**　A message can hold several contracts, up to 900,000 bytes. Each group has at most 5 messages in flight. A new session sends its first message alone, otherwise the first could be rejected after later ones were written, which leaves a gap.
- **Watermark**　It reaches a log entry only after all events up to and including it are acknowledged. The replicas then release the events.
- **Resending**　Any failed message ends the whole session, and sending restarts from the first unconfirmed message. A new leader also resends from the watermark, without matching again.
- **Backlog**　At 1 GiB of unconfirmed events, new orders and amends return `DOWNSTREAM_LAGGING` and cancels still work. At 2 GiB the group stops applying its log.

The topic needs 3 replicas, `min.insync.replicas=2`, no compaction, no unclean leader election, and write caching off on Redpanda, all checked at startup. The producer always runs with idempotence and `enable.gapless.guarantee`. `message.timeout.ms` is forced to 0, otherwise an expired message is lost while later ones are written.

### Market data

Book changes stay out of the MQ. Every node except the leader provides them over gRPC, and the leader answers `UNAVAILABLE`. See [market_data.proto](./crates/match-api/proto/market_data.proto).

| Interface | Content |
|---|---|
| `Subscribe` | Pushes public trades, and the current total and order count of each changed price. A count of 0 removes the price |
| `GetDepth` | All prices, and `seq`, the last market data number included |
| `SubscribeFills` | Returns the starting number `last_seq`, then pushes every later fill with both identities, numbered like the MQ events |

- **Alignment**　Each contract is numbered from 1 without gaps, the same on all nodes. Subscribe first, then pull the full book and drop changes numbered up to `seq`. Pull again on a gap.
- **Interruptions**　A subscription ends with `ABORTED` when the node installs a snapshot, becomes leader or shuts down, or when 65,536 items wait for the client. The client then aligns again and takes missed fills from the MQ. It stays open when the node loses the leader, so monitor the lag.
- **Fills are private**　`SubscribeFills` has no authentication, so keep it internal.
- **Which node**　Market makers use a dedicated Market Data Learner, which a failover does not interrupt. The market data service uses any Follower. Avoid the Snapshot Learner, it pauses while it builds a snapshot.

### Performance trade-offs

The project is at an early stage and uses gRPC to get features and recovery right first. On one machine an order takes about 1.4 ms from submit to reply. The WAL sync takes about 0.8 ms of that and a one-way gRPC message only about 15 µs, so the disk path comes first, then the transport. Processes on one machine will then use shared memory, which bypasses the kernel. Traffic between machines will use UDP, with retransmission and flow control in user space. Pinned threads will poll for messages, which avoids thread wake-ups. Aeron is a ready-made implementation of this approach.

## 2. Storage and recovery

### Upgrades and replay

Each Raft group starts at V1 with activation index zero. It tracks matching semantics (`engine`), the WAL payload format (`log`) and the snapshot body format (`snapshot`) separately. Submit all three targets together. Each can stay at its current value or advance by one. A rule change can advance `engine` alone.

1. Upgrade snapshot and market data learners first, then followers one at a time. Transfer leadership and upgrade the former leader. All replicas keep the active semantics throughout the rollout. To rehearse with a V1 node, set `supported_versions = { engine = 1, log = 1, snapshot = 1 }` at the top level of its TOML file. The default is the binary's maximum. Configuration can only lower that limit.
2. A node hosting the group forwards [GetVersion and ActivateVersion](./crates/match-api/proto/upgrade.proto) to its leader. The leader uses ReadIndex to establish the current version, then checks all configured and actual members, including learners. A member is `ready` when it responds with the same cluster ID, membership log ID and activation as the leader. Activation also requires support for the target on every node. Joint membership, missing members and insufficient capabilities block the change.
3. The leader replicates the expected activation index, membership log ID and target. Each replica checks the first two again at apply time and ignores stale proposals. A successful reply returns the activation index. The next command uses the new rules. A retry for the same target returns the original index. After a timeout or election, query the group before retrying. Downgrades are rejected.
4. With a snapshot at index 100 and activation at 120, restore the snapshot, replay 101 through 119 under the old rules, switch at 120 and process 121 onward under the new rules. Activation can finish before a new snapshot exists. Purge covered logs only after persisting the snapshot. Resync from a healthy replica if required recovery data is missing.

| Dimension | V1 | V2 |
|---|---|---|
| Matching | Initial rescheduling behavior | Rescheduling cannot create a missing contract or modify a delisted one |
| WAL payload | MessagePack | bincode with variable-width integers |
| Snapshot body | bincode with fixed-width integers | bincode with variable-width integers |

The fixed snapshot marker is `MATCH-SNAPSHOT\n`. The stable header stores the three versions, activation index, group ID, watermark and Raft metadata. SHA-256 covers the header and Zstd-compressed body. The learner freezes the activation and books together. Installing the snapshot restores the versions for subsequent replay.

`raft-log` still manages the WAL. Each entry payload starts with a little-endian 32-bit format number. A replica switches its local writer when it applies the activation. Already queued or replicated entries can retain the old encoding. Decode each record using its own tag. Only a committed activation changes the matching rules. Replicas can therefore use different encodings on disk.

After activation, every binary must support the active versions. Keep older readers and matching semantics as long as offline replicas, S3 backups or retained WALs can still need them. Future commands must also preserve wire compatibility during mixed deployments. This baseline starts at V1 and provides no migration from the previous demo.

### Snapshots

A snapshot holds all order books, trading schedules and unconfirmed events through one log entry. A million orders hold the lock for 0.1 s, so only the Snapshot Learner builds snapshots, after 128 MiB of new WAL or every 5 minutes.

1. The learner decodes the snapshot again and writes it to disk only if it equals the frozen state. Otherwise it stops the group.
2. It uploads to `<prefix>/market-<group_id>.snapshot` in S3, conditional on the ETag, so an old snapshot cannot replace a newer one.
3. The other nodes check every 5 seconds. They adopt a snapshot only if its checksum, log ID and membership match, and purge the WAL only after it is on disk.

Each cluster uses its own S3 prefix. The Snapshot Learner needs read and write access, the other nodes need read access and `s3:ListBucket`. While S3 or the learner is down, matching continues but the WAL keeps growing.

### Restart

| Local state | Behaviour |
|---|---|
| Snapshot intact, or complete WAL | Recover locally |
| Log purged, snapshot missing, damaged or too old | Fetch the latest snapshot from S3, then replay the WAL |
| Same, but S3 is down or its snapshot does not match the WAL | Refuse to start. Resync from a healthy replica |

If a running node lags too far behind, the leader forwards its snapshot, and the learner does not have to be online. Raise `install_snapshot_timeout_ms` (5,000 by default) for larger books.

## 3. Order book

Prices are `i64`, quantities `u64`, intermediate values `u128`. Orders at one price fill in FIFO order, and cancels take O(1).

- **Market orders**　Run as IOC with a protection price. It comes from the best opposite price and `slippage_bps`, rounded to a tick, down for buys and up for sells, and the stricter of it and `price_limit` applies. An empty opposite side is a rejection.
- **Self-trades**　The own resting order is cancelled and the taker continues, matched by `user_id`.
- **FOK**　Only the first 1,000 orders within the limit price are checked. Own orders use up a place but do not count as liquidity.
- **Open orders per user**　500 by default for both sides together, and adjustable for single users. A user at the limit can still take and amend, and a partly filled GTC order loses its remainder.
- **Other rules**　See `ContractRules`. The defaults are loose, so set them per contract.

### Amends

`AmendOrder` carries the order ID, the new price and the new total quantity, which includes what is already filled.

| Case | Result |
|---|---|
| Same price, total quantity not raised | Changed in place, keeps its place in the queue |
| New price or larger quantity | Goes to the back of the queue at its price. It trades at once if the price crosses, or is rejected if `PostOnly` |
| New total not above the filled quantity | The rest is cancelled, reported as `OrderCanceled` |

A rejected amend leaves the order unchanged. `OrderAmended` comes first, followed by the trades it causes. Running the same amend twice adds no quantity and causes no extra trade, but a late old amend overwrites a newer one.

### Order time and deduplication

The gateway supplies Unix time in nanoseconds as `timestamp_ns` and keeps `order_id` unique within a contract. A retry must keep every parameter.

| Case | Result |
|---|---|
| Timestamp more than 5 s ahead of the receiving node | `FUTURE_TIMESTAMP` |
| Timestamp more than 10 minutes before the latest minute of the contract | `StaleOrder` |
| Order ID still in the book or seen in the last 10 minutes | `DuplicateOrderId`, rejected orders use up their ID too |

**When the outcome is unknown**, these rejections say nothing about the original order. First look up `(contract_id, order_id)` in the event stream, at least up to the `last_seq` of the response. Retry unchanged only if the order is still wanted, and never replace the timestamp or order ID.

### Event time

The `timestamp_ns` of events and market data is the clock of the leader when it writes the log entry. It is replicated with the log, so it is the same on all replicas and in resent messages, and candles are assigned by it. Events from one log entry share one time, and `seq` gives their order. Within a contract the time never goes back, so keep the clocks of the voters in sync.

## 4. Observability

`group.metrics.snapshot()` returns the histograms and counters of a group, listed in [metrics.rs](./crates/match-raft/src/metrics.rs). In production, monitor unconfirmed bytes, watermark lag, WAL growth, the recovery point and free disk space.

# ADL selection and settlement

[中文](DESIGN.zh-CN.md) · [Risk and insurance](../counter/risk/DESIGN.md) · [Counter](../counter/DESIGN.md)

## Sources and decisions

See the [SDK revisions and mappings](../counter/risk/DESIGN.md#product-and-sources). Public rules describe observable outcomes. The denominators, rounding, tie breaks, reservations, topology and delivery design below are local policy.

- [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/auto-deleveraging) describes a mark-to-entry ratio times notional over account value and settlement at the previous mark. We measure directional return and use the transferred cost.
- [Bybit](https://www.bybit.com/en/help-center/article/Auto-Deleveraging-ADL) ranks leveraged returns and uses bankruptcy prices under its insurance rules. [V5 indicators](https://bybit-exchange.github.io/docs/v5/enum#adlrankindicator) inform the five public levels. This system requires profit at both valuations and keeps any uncovered exposure.
- [OKX](https://www.okx.com/help/iv-introduction-to-auto-deleveraging-adl) uses directional PnL ratios, factors cumulative size into its indicator and may close at bankruptcy near fund exhaustion. We use headcount for display only.
- [Binance USDⓈ-M](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#position-adl-quantile-estimation) exposes quantiles 0 through 4. We use 1 through 5 from low to high and 0 to clear. Fund thresholds come from local policy.

## Ranking

An ADL instance owns its configured contracts. Each active scanner computes rankings from the contract's position index. Exclude system accounts, frozen scopes, missing marks, nonpositive equity, unprofitable positions and exhausted quantities. Subtract existing reduce-only holds, using the larger exposure during an amendment. Execution candidates must also profit at the bankruptcy price.

For unrealized profit U, basis C, marked notional N and scope equity E, use floor(floor(U × 10⁹ / C) × N / E). This measures return times effective leverage. Use i128 intermediates and saturate at u64. Order by descending score, then ascending shard and user. Low-frequency summaries contain user and score pairs per direction. Only fresh summaries from every shard produce levels. With zero-based rank i among n users the level is 5 − floor(5i/n). Send adl_level changes through the counter and retain nonzero levels in the account snapshot.

POST /select concurrently pulls K rows from /risk/top on each shard. Merge by the same keys and request more only where the tail can still outrank the current best. Restart inconsistent pagination on replica, generation, applied position or price basis changes. Missing shards or no eligible position suspend assignment. A two-second hold belongs to task_id. Retries with the same ID exclude their own hold from deductions. Other requests subtract holds for the same candidate version. Losing this cache cannot release counter exposure.

Each shard partitions candidates at the requested page limit and sorts only the required prefix. Both operations use the same key to keep ties stable across pages. The service orders the lamp summaries once across shards.

## Recovery contract

Look up the original receipt first. On first delivery the candidate version must lie between the opening and current user versions for this contract. Internal `opened` stores the first published u64 user version on entry from flat and is cleared on exit. The task already carries the candidate version. Partial closes and margin changes preserve continuity. Reopening even on the same side requires a zero receipt. Legacy positions without an opening version accept only the current version. Otherwise return zero and allow reselection.

1. In Adl, the source leader checks contract, side, price version, open exposure and book finality. It persists InFlight before publication. task_id combines source shard, batch and attempt number. Persist source and target shards and accounts, candidate version, contract, signed system lots, takeover price, parameter version and the last funding cut in nanoseconds (absent before the first settlement). The opposite side follows from the sign. At most one outstanding task per batch. Wait for its terminal before using the rest.
2. The source counter publishes the committed task to Kafka. The adl-service instance owning the destination partition calls /risk/task. The destination returns an existing receipt first, including after funding. On first delivery it commits zero execution if `funded_at_ns` differs from its last cut, settlement is due or pending, or the contract has closed. Otherwise it checks side, locks, reservations and profit at that price. Only the source waits for its own outstanding receipts on this contract. It settles the resulting system position. Position changes can reduce the executable quantity. Release margin and allocate cost only on actual lots. No matching fee. Commit the full task, actual lots, pnl and target log_index even for zero. An identical delivery returns that original terminal. A changed payload for the same key fails.
3. Publish the receipt under the same key to the source partition and call /risk/ack. Verify task equality and quantity bounds, close actual lots at basis and store the confirmation. Only then select for the remainder, excluding processed candidate versions. Until then, only retry the same task. Both terminals and pending work survive snapshots. Commit offsets only after the next hop succeeds. Between commits, reconcile the transient open-interest difference using destination actuals awaiting source confirmation.
4. Invalid prices stop new assignments. Locked tasks can finish at their fixed price. A broker outage leaves exposure and assignments intact. Monitor /risk/state/{shard}, /status/{shard}, queue lag and uncovered batches. Resume with the same directories, topology and topic. Deduplication records currently have no expiry.

## Deployment

Run one `adl-service` process per instance. Two routing rules apply.

- Route /summary and /select for a contract to one active endpoint covering that contract. For failover, switch both paths to a replica with the same coverage. Summaries and holds rebuild in memory. Without a route, new selections wait. Kafka ownership does not move HTTP routes.
- Every instance must reach all voting counters. Use the same dedicated topic, shard count, token and cluster. The destination user shard selects the partition, including for contracts outside the local ranking set. The task goes to the target shard and its receipt to the source shard. Keep exactly one partition per shard.

Each process waits for partition leaders, validates the count and subscribes once. The topic name remains the group ID. The consumer refreshes metadata every second by default. The [Kafka group](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) uses classic range assignment. Each partition has one owner in a stable group. Grant the service permission to describe its group. An empty assignment triggers a group check once the group stabilizes. Rejoin if there are enough partitions for every member or if all members received the same assignment. Otherwise the surplus member stays idle until the next rebalance and can still serve rankings. Stop all previous manual consumers before switching. Preserve the topic, keys, message format and committed offsets. A missing offset starts at the earliest retained record.

Pause only the current partition and keep polling the group. Request a task offset commit after Kafka acknowledges the matching receipt. Request a receipt offset commit only after /risk/ack returns true. On [rebalance](https://docs.rs/rdkafka/0.40.0/rdkafka/consumer/trait.ConsumerContext.html), cancel old retries and clear pauses. A crash requires group failure detection and reassignment. The new owner resumes from committed offsets. An outstanding RPC, a failed asynchronous commit or a lost response can cause replay. The counters deduplicate by task ID and payload, including zero fills. Never release the source reservation on a timeout.

Restrict access to the topic, internal endpoints and x-risk-token. Supply real tokens and broker settings through protected configuration files. Monitor consumer lag, group membership and commit failures.

This example shows the risk object added to each counter node for one contract, three voters, two learners and two user shards. All contracts in the counter must have rules and an ADL route. fund and red_line are per-shard micro-USDT. version identifies the rule set. band_bps bounds the first system IOC. lease_ms bounds scanner authority. ttl_ms in the ADL service bounds mark age and should match the counter price budget.

```json
{
  "version": 1,
  "rules": {
    "1": {
      "tiers": [
        {"cap": 300000000000, "bps": 500, "deduction": 0, "max_leverage": 10},
        {"cap": 1000000000000000, "bps": 1000, "deduction": 15000000000, "max_leverage": 5}
      ],
      "tick": 1, "step": 1, "liquidity": 10000, "maker_bps": 2, "taker_bps": 5
    }
  },
  "fund": 100000000000, "red_line": 10000000000, "band_bps": 100,
  "lease_ms": 500, "adl": {"1": "http://127.0.0.1:8530"},
  "queue": {"topic": "perp-adl", "client": {"bootstrap.servers": "127.0.0.1:9092"}},
  "token": "<internal-token>"
}
```

Use one adl.json per instance. Set scanners to learner URLs and peers to voting counter addresses.

```json
{
  "listen": "127.0.0.1:8530", "contracts": [1], "shards": 2, "k": 32,
  "scanners": ["http://127.0.0.1:8404","http://127.0.0.1:8407"],
  "peers": ["127.0.0.1:8401","127.0.0.1:8402","127.0.0.1:8403"],
  "ttl_ms": 1000, "token": "<internal-token>",
  "queue": {"topic": "perp-adl", "client": {"bootstrap.servers": "127.0.0.1:9092"}}
}
```

Build at the workspace root. Run each service separately. Start matching, prices and ordinary report settlement as described in the counter documentation. Bootstrap one voter once on first initialization only. Start each other voter and learner with its own configuration and persistent directory.

```sh
cargo build --locked --release --bins -p counter-server -p adl-service -p private-gateway
target/release/adl-service adl.json
target/release/counter-server node.json
```

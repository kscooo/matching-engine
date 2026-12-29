# ADL selection and settlement

[中文](DESIGN.zh-CN.md) · [Risk and insurance](../risk-engine/DESIGN.md) · [Counter](../counter-server/DESIGN.md)

## Sources and decisions

See the [SDK revisions and mappings](../risk-engine/DESIGN.md#product-and-sources). Public rules describe observable outcomes. The denominators, rounding, tie breaks, reservations, topology and delivery design below are local policy.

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

1. In Adl, the source leader checks contract, side, price version, open exposure and book finality. It persists InFlight before publication. task_id combines source shard, batch and attempt number. Persist source and target shards and accounts, candidate version, contract, signed system lots, takeover price and parameter version. The opposite side follows from the sign. At most one outstanding task per batch. Wait for its terminal before using the rest.
2. The source relay sends the committed task to Kafka. The independent counter-adl-relay calls /risk/task on the destination. Its leader checks current side, locks, reservations and profit at that price. Position changes can reduce the executable quantity. Release margin and allocate cost only on actual lots. No matching fee. Commit the full task, actual lots, pnl and target log_index even for zero. An identical delivery returns that original terminal. A changed payload for the same key fails.
3. Publish the receipt under the same key to the source partition and call /risk/ack. Verify task equality and quantity bounds, close actual lots at basis and store the confirmation. Only then select for the remainder, excluding processed candidate versions. Until then, only retry the same task. Both terminals and pending work survive snapshots. Commit offsets only after the next hop succeeds. Between commits, reconcile the transient open-interest difference using destination actuals awaiting source confirmation.
4. Invalid prices stop new assignments. Locked tasks can finish at their fixed price. A broker outage leaves exposure and assignments intact. Monitor /risk/state/{shard}, /status/{shard}, queue lag and uncovered batches. Resume with the same directories, topology and topic. Deduplication records currently have no expiry.

## Deployment

Use one dedicated access-controlled topic with a partition per user shard. The partition number is the destination shard. The worker assigns one consumer per partition and uses the topic as its offset group. Configure one active relay per cluster. Restarting it may redeliver uncommitted work. Protect service transport and restrict internal endpoints including the x-risk-token header. Provide actual random tokens and broker settings through protected configuration files.

This example shows the risk object added to each counter node for one contract, three voters, two learners and two user shards. All contracts in the counter must have rules and an ADL route. fund and red_line are per-shard micro-USDT. version identifies the rule set. band_bps bounds the first system IOC. lease_ms bounds scanner authority. ttl_ms in the ADL service bounds mark age and should match the counter price budget.

```json
{
  "version": 1,
  "rules": {
    "1": {
      "tiers": [
        {"cap": 300000000000, "bps": 500, "deduction": 0},
        {"cap": 1000000000000000, "bps": 1000, "deduction": 15000000000}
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

Use adl.json for selection and relay.json for counter delivery. The addresses must match the configured nonvoters and voters respectively.

```json
{
  "listen": "127.0.0.1:8530", "contracts": [1], "shards": 2, "k": 32,
  "scanners": ["http://127.0.0.1:8404","http://127.0.0.1:8407"],
  "ttl_ms": 1000, "token": "<internal-token>"
}
```

```json
{
  "peers": ["127.0.0.1:8401","127.0.0.1:8402","127.0.0.1:8403"],
  "shards": 2, "token": "<internal-token>",
  "queue": {"topic": "perp-adl", "client": {"bootstrap.servers": "127.0.0.1:9092"}}
}
```

Build at the workspace root. Run each service separately. Start matching, prices and ordinary report settlement as described in the counter documentation. Bootstrap one voter once on first initialization only. Start each other voter and learner with its own configuration and persistent directory.

```sh
cargo build --locked --release --bins -p counter-server -p adl-service -p private-gateway
target/release/adl-service adl.json
target/release/counter-adl-relay relay.json
target/release/counter-server node.json
```

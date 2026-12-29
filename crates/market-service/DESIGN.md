# Linear USDT perpetual market data

[中文](DESIGN.zh-CN.md) · [Configuration](example.toml) · [Fields and sources](../market-core/DESIGN.md) · [Pricing](../price-service/DESIGN.md) · [Client recovery](../public-gateway/DESIGN.md) · [Storage](../bar-writer/DESIGN.md)

## Deployment

Build with `cargo build --release --locked --workspace`. Each process accepts one TOML file. Set addresses, topic names and prefixes for the deployment. Contract IDs follow listing administration. Assign one static publisher with `push=true` per contract. Route all gateways to it. Read replicas independently rebuild with `push=false` and serve HTTP and LocalMarket. Withdraw the old route before activating a replacement and reconnect from a snapshot. Pricing has its own election.

```sh
target/release/market-service crates/market-service/example.toml
target/release/price-service crates/price-service/example.toml
target/release/public-gateway crates/public-gateway/example.toml
target/release/bar-writer crates/bar-writer/example.toml
```

Run these separately. Give the pricing standby another bind address and the same etcd prefix, instruments and calculation settings. Provision two uncompacted topics and a PostgreSQL database. The writer creates tables. Use the dedicated market Learners' market_data_addr and admin_addr for the listing plan. Market makers retain their own direct Learner. Expose only public queries and gateway WebSockets behind the edge proxy. Keep the internal feed, gRPC, etcd, database and broker private. The deployment provides transport protection and access controls.

## Subscription and recovery

1. GetContract checks the plan and report watermark through the leader's ReadIndex. Open SubscribeFills on a candidate and require its empty first frame to cover that watermark. A synchronized pending book can be empty. Admission still follows the trading window.
2. Subscribe before GetDepth. Allow up to 128 MiB for a snapshot. Skip overlapping items individually and require contiguous first_seq plus position for the rest. Trades consume sequence numbers and supply a local price reference. Coalesce absolute size and order count by side and level. Zero orders delete. Publish the entire inclusive range after applying it.
3. SubscribeFills exclusively supplies the public tape. Recover through its anchor using the database and complete reports before reading the live stream. Event.seq naturally skips non-trades. Depth numbering has no conversion to report IDs. Missing trades on reconnect populate the query view. Clients reload summary and deduplicate by trade_id. A more recent database checkpoint suppresses any covered live prefix.
4. Probe the plan and report progress every 250 ms. Check depth when reports advance without a book update, allowing rejection-only traffic. Probe timeout is 800 ms. Repeat idle quotes without changing time or sequence. On promotion, EOF, gap, invalid plan or failed probe, withdraw the book, send ready=false and close feeds before rotating nodes. Delisting ends the subscription. Persisted history remains queryable.
5. Price bars use Prices.Watch independently. Verify persisted predecessors on startup, epoch changes and gaps. Buffer up to 4096 updates during recovery and repeat on further gaps. Degraded prices produce no bars. A complete broker prefix can replace a missing database checkpoint. A failed continuity check suspends the affected view only.

## Queries

| Path | Result |
|---|---|
| GET /depth/1?limit=20 | Best first. Omit limit for full depth. Unsynchronized books return 503 |
| GET /summary/1 | Plan, BBO, latest 512 trades, rolling ticker and price bar readiness. Null indicates unavailability or an empty ticker window |
| GET /bars/1?kind=trade&period=5&limit=100 | trade, index or mark. Period in minutes. Up to 1500 hot bars, oldest first, including the current bucket |
| GET /bars/1?kind=mark&period=1&before=30000000 | Closed minutes strictly before the supplied Unix minute, rolled up to the requested period. Align before for whole buckets |
| WS /feed/1 | Private transport. Snapshot followed by bounded broadcast. Heartbeat every 500 ms. Disconnect on lag or one-second write timeout |

# Perp Exchange

[简体中文](./README.zh-CN.md) · [System design](./DESIGN.md) · [Deployment](#deployment) · [Matching benchmarks](./BENCHMARK.md)

Perp Exchange is an end-to-end trading system for **USDT-margined linear perpetual futures**, written in Rust. It handles order entry, matching, settlement, market data and liquidation.

## From order entry to settlement

The exchange shards accounts by **user** and order books by **contract**. Both use OpenRaft. The account service replicates changes to balances and positions. The matching engine replicates ordered commands so each replica builds the same book.

1. The [account service](./crates/counter-server/DESIGN.md) checks margin and position limits, reserves collateral and commits the order before submitting it for matching.
2. The [matching engine](./DESIGN.md#order-book) executes orders in price-time priority and publishes [execution reports](./crates/match-api/proto/events.proto) through Kafka or Redpanda.
3. Settlement applies each fill to both accounts, updates positions and fees, and releases the corresponding reserves. The [private WebSocket](./crates/private-gateway/DESIGN.md) delivers each user’s updates.

**Order acceptance, execution and settlement are separate events.** Use the [order receipt](./crates/counter-server/DESIGN.md#admission-and-reconciliation) to check delivery status and find the report that settled the request.

The current [contract specification](./crates/counter-margin/DESIGN.md) uses whole USDT per BTC and a lot size of 0.001 BTC. The ledger records amounts in micro-USDT and requires 10% initial margin.

## Market data and risk

| Component | Responsibilities |
|---|---|
| [Market data](./crates/market-service/DESIGN.md) and [public WebSocket](./crates/public-gateway/DESIGN.md) | Rebuild order books from snapshots and deltas, stream depth, trades and tickers, and serve [historical candles](./crates/bar-writer/DESIGN.md). |
| [Index and mark prices](./crates/price-service/DESIGN.md) | Filter spot quotes from multiple venues, calculate a weighted index and adjust it with a smoothed local basis to produce the mark price. |
| [Margin](./crates/counter-margin/DESIGN.md) and [liquidation](./crates/risk-engine/DESIGN.md) | Monitor isolated and cross margin. The account leader rechecks risk before canceling orders, reducing positions in stages or transferring exposure to a system account. |
| [Insurance fund](./crates/risk-engine/DESIGN.md#execution-and-insurance) and [auto-deleveraging (ADL)](./crates/adl-service/DESIGN.md) | The fund absorbs losses on positions taken over by the system. If capital is insufficient, ADL ranks eligible counterparties and the ledger settles reductions across account shards. |

If a required mark price expires or becomes unavailable, the exchange pauses new risk-increasing orders and liquidation decisions for the affected accounts. Cancellations and settlement continue.

## Deployment

**Keep internal services on a trusted network.** Matching ports use plaintext without authentication. Provide TLS, authentication, authorization and rate limits at the edge.

Install Rust 1.100+, a C compiler and make. Build all executables from the repository root.

```sh
cargo build --locked --release --workspace --bins
```

### Exchange services

Provision Kafka or Redpanda, etcd and PostgreSQL. Create `match-events` with one partition, `perp-prices` with the partition count from the price configuration and `perp-adl` with one partition per account shard. Follow the [replication requirements for execution reports](./DESIGN.md#delivery-and-market-data).

The commands below start the [bar writer](./crates/bar-writer/example.toml), [market data service](./crates/market-service/example.toml), two [price publishers](./crates/price-service/example.toml) and the [public gateway](./crates/public-gateway/example.toml). Run each process separately. Both publishers must use the same instruments and calculation settings.

1. Start the [matching cluster](#matching-cluster) with two market data learners. Register the contract through [ListContract](./crates/match-api/proto/contract_admin.proto). Use the same contract ID and trading schedule across services.
2. Copy each service's `crates/<service>/example.toml` to the files below. Set the database, feeds, cluster and listen addresses. Bind the second price publisher to 8511 with the same election prefix and price topic.
3. Prepare JSON using the [counter](crates/counter-server/DESIGN.md#deployment), [risk and relay](crates/adl-service/DESIGN.md#deployment) and [private gateway](crates/private-gateway/DESIGN.md#configuration) templates. Use identical risk and [clearing](crates/counter-server/DESIGN.md#funding-and-delisting) policies on three voters and two scanners. Set the first funding time before starting. Replace all example tokens. Start archive, counter, settlement, ADL selection, relay and private gateway. Bootstrap one voter once. Verify synchronized books and at least two fresh sources before opening trading.

```sh
target/release/bar-writer writer.toml
target/release/market-service market.toml
target/release/price-service price-a.toml
target/release/price-service price-b.toml
target/release/public-gateway public.toml
```

Check [market data readiness](./crates/market-service/DESIGN.md#queries) with `GET /summary/1` for contract 1. Check each account shard with `GET /status/{shard}?consistent=true` on its leader.

### Matching cluster

The [Kubernetes manifest](./deploy/match.yaml) deploys the matching cluster only. To run the matching nodes directly, copy `match.toml` from its ConfigMap. Configure peer addresses, storage, Kafka and S3. All nodes share the configuration and start with distinct IDs.

```sh
target/release/match-server match.toml --node-id 1
```

The sample has voters 1–3 and snapshot learner 4. To use the two feeds in the market data example, add nodes 5 and 6 to `nodes`, set `market_data_learners = [5, 6]` on the target groups and run six replicas. Follow the existing address pattern, such as `match-5.match:7000` for replication and `match-5.match:7002` for market data.

Reserve `match` for peer discovery and forwarding. The account service uses [Submit](./crates/match-api/proto/order_entry.proto) through `match-client`. Restrict `admin_addr` to authorized services. Operators can reach the upgrade service with `kubectl port-forward match-1 7004`.

Groups form when all voters arrive. One failed group stops the process. Allow restarts and alert on repeated exits. **Never rejoin a voter with an empty data directory.** This loses votes and acknowledged logs. Without S3 the matching WAL grows indefinitely.

### Containers and rolling updates

Build the image with `docker build -t match-server .`. It includes all service binaries and starts `match-server` by default. Select a different service with `--entrypoint`.

```sh
docker run --rm --network host --entrypoint market-service -v "$PWD/market.toml:/config.toml:ro" match-server /config.toml
```

For Kubernetes, set the matching replica count and a reachable image in the manifest, grant the service account S3 access and run `kubectl apply -f deploy/match.yaml`. Place nodes on separate hosts with movable volumes. Check all pods before updating one at a time in descending order. Each pod must [stay ready](./DESIGN.md#readiness-during-a-rollout) for 10 seconds before the next update.

## Benchmarks

`match-bench` measures the matching cluster. It starts three local voters and reports throughput, latency, resource use and per-group metrics as JSON. Use a real disk for `TMPDIR`. Choose `--entry queue`, `leader` or `follower` to measure the local queue, direct gRPC or forwarding.

```sh
cargo run --release --locked -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384
```

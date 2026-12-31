# Perp Exchange

[简体中文](./README.zh-CN.md) · [Project status and scope](#project-status-and-scope) · [Source layout](./DESIGN.md#source-layout) · [System design](./DESIGN.md) · [Deployment](#deployment)

Perp Exchange is a trading system for **USDT-margined linear perpetual futures**. It handles order entry, matching, settlement, market data and liquidation.

## Project status and scope

We are porting the existing system to Rust one module at a time. Our current focus is completing the perpetual futures rewrite, with unified accounts planned for a later stage. Work on deterministic simulation testing (DST) is underway so we can reproduce concurrency issues and failures.

**We deliberately keep our end-to-end (E2E) and load test suites closed source.** These cases capture our experience in verifying trading correctness, recovery and performance under load. They are a core competitive advantage.

This repository includes the margin checks, liquidation logic and auto-deleveraging (ADL) used in perpetual futures trading. Funding accounts, on-chain deposits and withdrawals, platform risk management and market making will remain closed source.

To discuss access to the source code for all modules, open a [GitHub issue](https://github.com/kscooo/perp-exchange/issues).

## From order entry to settlement

The exchange shards accounts by **user** and order books by **contract**. Both use OpenRaft. The account service replicates changes to balances and positions. The matching engine replicates ordered commands so each replica builds the same book.

1. The [account service](./crates/counter/DESIGN.md) checks margin and position limits, reserves collateral and commits the order before submitting it for matching.
2. The [matching engine](./DESIGN.md#order-book) executes orders in price-time priority and publishes [execution reports](./crates/matching/protocol/proto/events.proto) through Kafka or Redpanda.
3. Settlement applies each fill to both accounts, updates positions and fees, and releases the corresponding reserves. The [private WebSocket](./crates/push/private/DESIGN.md) delivers each user’s updates.
4. The [history service](./crates/history/DESIGN.md) archives completed orders and their fills. The counter combines archived orders with those awaiting archival when serving history queries.

**Order acceptance, execution and settlement are separate events.** Use the [order receipt](./crates/counter/DESIGN.md#admission-and-reconciliation) to check delivery status and find the report that settled the request.

The current [contract specification](./crates/counter/margin/DESIGN.md) uses whole USDT per BTC and a lot size of 0.001 BTC. The ledger records amounts in micro-USDT and defaults to 10× leverage, capped by the first tier. Risk-enabled accounts support [per-contract leverage](./crates/counter/DESIGN.md#leverage).

## Market data and risk

| Component | Responsibilities |
|---|---|
| [Market data](./crates/market/depth/DESIGN.md) and [public WebSocket](./crates/push/public/DESIGN.md) | Rebuild order books from snapshots and deltas, stream depth, trades and tickers, and serve [historical candles](./crates/market/kline/DESIGN.md). |
| [Index and mark prices](./crates/market/price/DESIGN.md) | Filter spot quotes from multiple venues, calculate a weighted index and adjust it with a smoothed local basis to produce the mark price. |
| [Margin](./crates/counter/margin/DESIGN.md) and [liquidation](./crates/counter/risk/DESIGN.md) | Monitor isolated and cross margin. The account leader rechecks risk before canceling orders, reducing positions in stages or transferring exposure to a system account. |
| [Insurance fund](./crates/counter/risk/DESIGN.md#execution-and-insurance) and [auto-deleveraging (ADL)](./crates/adl/DESIGN.md) | The fund absorbs losses on positions taken over by the system. If capital is insufficient, ADL ranks eligible counterparties and the ledger settles reductions across account shards. |

If a required mark price expires or becomes unavailable, the exchange pauses new risk-increasing orders and liquidation decisions for the affected accounts. Cancellations and settlement continue.

## Deployment

**Keep internal services on a trusted network.** Matching ports use plaintext without authentication. Provide TLS, authentication, authorization and rate limits at the edge.

Install Rust 1.100+, a C compiler and make. Build all executables from the repository root.

```sh
cargo build --locked --release --workspace --bins
```

### Exchange services

Provision Kafka or Redpanda, etcd and PostgreSQL. Create `match-events`, `counter-0` and `counter-1` with one partition each, `perp-prices` with the partition count from the price configuration and `perp-adl` with one partition per account shard. Create a separate [order history](./crates/history/DESIGN.md) topic with one partition per account shard. Follow the [replication requirements for execution reports](./DESIGN.md#delivery-and-market-data).

The commands below start the [bar writer](./crates/market/kline/example.toml), [market data service](./crates/market/depth/example.toml), two [price publishers](./crates/market/price/example.toml) and the [public gateway](./crates/push/public/example.toml). Run each process separately. Both publishers must use the same instruments and calculation settings.

1. Start the [matching cluster](#matching-cluster) with two market data learners. Follow the [listing procedure](./crates/admin/DESIGN.md) to register the contract with `ListContract`. Use the same contract ID and trading schedule across services.
2. Copy the four linked `example.toml` files to the configuration paths in the commands below. Set the database, feeds, cluster and listen addresses. Bind the second price publisher to 8511 with the same election prefix and price topic.
3. Prepare JSON using the [counter](crates/counter/DESIGN.md#deployment), [risk and ADL](crates/adl/DESIGN.md#deployment) and [private gateway](crates/push/private/DESIGN.md#configuration) templates. Use identical risk and [clearing](crates/counter/DESIGN.md#funding-and-delisting) policies on three voters and two scanners. Set the same initial funding schedule in matching `rules.funding` and counter configuration before the first payment. For [online changes](crates/admin/DESIGN.md#online-interval-changes), call `ContractAdmin.SetFundingInterval` and keep the counter configuration unchanged. Replace all example tokens. Start archive, counter, one `counter-settle` per shard, `adl-service` and private gateway. Bootstrap one voter once. Verify synchronized books and at least two fresh sources before opening trading.

```sh
target/release/bar-writer writer.toml
target/release/market-service market.toml
target/release/price-service price-a.toml
target/release/price-service price-b.toml
target/release/public-gateway public.toml
```

Check [market data readiness](./crates/market/depth/DESIGN.md#queries) with `GET /summary/1` for contract 1. Check each account shard with `GET /status/{shard}?consistent=true` on its leader.

### Matching cluster

The [Kubernetes manifest](./deploy/match.yaml) deploys the matching cluster only. To run the matching nodes directly, copy `match.toml` from its ConfigMap. Configure peer addresses, storage, Kafka and S3. All nodes share the configuration and start with distinct IDs.

```sh
target/release/match-server match.toml --node-id 1
```

The sample has voters 1–3 and snapshot learner 4. To use the two feeds in the market data example, add nodes 5 and 6 to `nodes`, set `market_data_learners = [5, 6]` on the target groups and run six replicas. Follow the existing address pattern, such as `match-5.match:7000` for replication and `match-5.match:7002` for market data.

Reserve `match` for peer discovery and forwarding. The account service uses [Submit](./crates/matching/protocol/proto/order_entry.proto) through `match-client`. Restrict `admin_addr` to authorized services. Operators can reach the upgrade service with `kubectl port-forward match-1 7004`.

Groups form when all voters arrive. One failed group stops the process. Allow restarts and alert on repeated exits. **Never rejoin a voter with an empty data directory.** This loses votes and acknowledged logs. Without S3 the matching WAL grows indefinitely.

### Containers and rolling updates

Build the image with `docker build -t match-server .`. It includes all service binaries and starts `match-server` by default. Select a different service with `--entrypoint`.

```sh
docker run --rm --network host --entrypoint market-service -v "$PWD/market.toml:/config.toml:ro" match-server /config.toml
```

For Kubernetes, set the matching replica count and a reachable image in the manifest, grant the service account S3 access and run `kubectl apply -f deploy/match.yaml`. Place nodes on separate hosts with movable volumes. Check all pods before updating one at a time in descending order. Each pod must [stay ready](./DESIGN.md#readiness-during-a-rollout) for 10 seconds before the next update.

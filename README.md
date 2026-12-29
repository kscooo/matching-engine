# Matching Engine

[简体中文](./README.zh-CN.md) · [Design](./DESIGN.md) · [Benchmarks](./BENCHMARK.md)

Rust and OpenRaft 0.10 replicate in-memory order books by contract range. Clients submit orders and read market data over gRPC. Kafka or Redpanda carries execution reports.

## Deployment

**Deploy only on an isolated private network.** All ports use plaintext without authentication.

In the [deployment manifest](./deploy/match.yaml), copy `match.toml` from the ConfigMap. Set the peer addresses, disk, Kafka and S3. All nodes share the file. Install Rust 1.100+, a C compiler and make, then start each node with its own ID.

```sh
cargo build --release -p match-server
./target/release/match-server match.toml --node-id 1
```

For Kubernetes, build with `docker build -t match-server .`, set a reachable image in the manifest, grant the service account S3 access and run `kubectl apply -f deploy/match.yaml`. Place voters 1–3 and snapshot node 4 on separate hosts with movable volumes. Check all pods before rolling one at a time in descending order. Each must [stay ready](./DESIGN.md#readiness-during-a-rollout) for 10 seconds.

Reserve `match` for peer discovery and forwarding. Clients use `match-client`. Restrict optional `admin_addr` to the listing service for [ListContract](./crates/match-api/proto/contract_admin.proto). Once trading opens, the gateway can call [Submit](./crates/match-api/proto/order_entry.proto). Operators reach the upgrade service with `kubectl port-forward match-1 7004`.

For a dedicated feed, add a node to `nodes` with `{ id = 5, addr = "match-5.match:7000" }`. In the target `[[groups]]` entry, set `market_data_learners = [5]`. Run node 5 on a separate host (`replicas: 5` in the sample) and subscribe at `match-5.match:7002`.

Groups form when all voters arrive. One failed group stops the process. Allow restarts and alert on repeated exits. **Never rejoin a voter with an empty directory.** That loses votes and acknowledged logs. Without S3 the WAL grows indefinitely.

## USDT linear perpetual services

Build every executable with `cargo build --locked --release --workspace --bins`. The image defaults to matching. Use `--entrypoint` for other services. Supervise each process separately. Terminate TLS, bind identity, authorize requests and rate limit at ingress. Restrict internal endpoints to trusted networks.

1. Configure matching and two market data learners. Create a single-partition `match-events` topic, `perp-prices` with the configured partition count and `perp-adl` with one partition per user shard. Provision etcd and PostgreSQL. List the contract through the admin service.
2. Copy each service's `crates/<service>/example.toml` to the files below. Set the database, feeds, cluster and listen addresses. Bind the second price publisher to 8511 with the same election prefix and price topic.
3. Prepare JSON using the [counter](crates/counter-server/DESIGN.md#deployment), [risk and relay](crates/adl-service/DESIGN.md#deployment) and [private gateway](crates/private-gateway/DESIGN.md#configuration) templates. Add the same risk object to three voters and two scanners. Replace all example tokens. Start archive, counter, settlement, ADL selection, relay and private gateway. Bootstrap one voter once. Verify synchronized books and at least two fresh sources before opening trading.

```sh
target/release/bar-writer writer.toml
target/release/market-service market.toml
target/release/price-service price-a.toml
target/release/price-service price-b.toml
target/release/public-gateway public.toml
```

Running the market service in a container

```sh
docker run --rm --network host --entrypoint market-service -v "$PWD/market.toml:/config.toml:ro" match-server /config.toml
```

## Benchmarks

Use a real disk for `TMPDIR`. The CLI starts three local voters and reports throughput, latency, resource use and per-group metrics as JSON. Choose `--entry queue`, `leader` or `follower` to measure the local queue, direct gRPC or forwarding.

```sh
cargo run --release --locked -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384
```

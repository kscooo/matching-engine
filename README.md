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

## Tests and benchmarks

Use a real disk for `TMPDIR`. Limit concurrency to stay within the open file budget. Tests include mock S3 and Kafka and a million-order snapshot. Linux also injects sync failures and truncates unsynced data to simulate power loss.

```sh
cargo test --locked -p match-bench -- --test-threads=4
cargo run --release -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384
MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults
MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture
```

For [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html), create bucket `matching-e2e` and set `MATCH_E2E_MOTO_PORT`. For three or more test brokers, set `MATCH_E2E_KAFKA_BROKERS` and run `cargo test -p match-bench --test cluster real_cluster -- --ignored`.

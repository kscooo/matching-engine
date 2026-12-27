# Matching Engine

English | [简体中文](./README.zh-CN.md)

A matching engine built with **Rust, OpenRaft 0.10 and in-memory order books**. Contracts are sharded into Raft groups, events go to Kafka or Redpanda, and every node except the leader serves market data over gRPC. The project is at an early stage, see [performance trade-offs](./DESIGN.md#performance-trade-offs).

[Design](./DESIGN.md) · [Benchmarks](./BENCHMARK.md)

## Deployment

Rust 1.100 or later, a C compiler and `make` are required. All nodes use the same config and differ only in `--node-id`:

```bash
cargo build --release -p match-server
./target/release/match-server match.toml --node-id 1
```

```toml
data_dir = "/data/match"
raft_addr = "0.0.0.0:7000"
order_addr = "0.0.0.0:7001"
market_data_addr = "0.0.0.0:7002"
admin_addr = "0.0.0.0:7003"
ready_addr = "0.0.0.0:7005"
nodes = [
  { id = 1, addr = "match-1:7000" },
  { id = 2, addr = "match-2:7000" },
  { id = 3, addr = "match-3:7000" },
  { id = 4, addr = "match-4:7000" },
]

[kafka]
client = { "bootstrap.servers" = "broker-1:9092,broker-2:9092" }
topic = "match-events"

[s3]
bucket = "matching-snapshots"
prefix = "cluster-a"

[[groups]]
id = 1
contract_range = [1, 999999]
voters = [1, 2, 3]
snapshot_learners = [4]
```

The voters form the cluster by themselves once all are up, and recover by themselves after a restart. Without `[s3]` there is no snapshot backup and the WAL keeps growing. A group can also have `market_data_learners`. The voters of a group cannot be changed through the config yet.

If any group stops abnormally, the process exits, and the other groups on the node change leaders too. It can restart automatically. The node holds the WAL directory lock during recovery and rewrites and flushes the recovered segments before serving requests. A dead disk makes the restarts fail repeatedly, so alert on the restart count. A voter must not rejoin with an emptied data directory, because it would forget its votes and the log entries it confirmed.

To deploy on Kubernetes, first adapt the image, Kafka, S3 and disk in [deploy/match.yaml](./deploy/match.yaml). Grant S3 access to the service account of the pods:

```bash
docker build -t match-server .
kubectl apply -f deploy/match.yaml
```

Use `match-client` for client traffic. The headless `match` service is reserved for Raft discovery. The manifest uses `match-config` so existing pods retain their original configuration. Keep the optional `ready_addr` internal. A rollout advances after all local groups pass the [readiness check](./DESIGN.md#readiness-during-a-rollout) and the pod stays ready for 10 seconds.

Nodes 1 to 3 vote and node 4 takes the snapshots, each on its own machine. An update replaces one node at a time, starting from the highest number. The disk must be able to follow its pod to another machine. With local disks, a node does not come back once its machine is lost. The upgrade port listens inside the pod only, so reach it with `kubectl port-forward match-1 7004`.

The listing service [manages contracts](./DESIGN.md#listing-and-delisting) through `admin_addr`. Restrict this port to the listing service. Omit the setting to disable the listener. This example opens trading in three days and ends it seven days later.

```rust
let mut admin = ContractAdminClient::connect("http://match-1:7003").await?;
let day = 86_400_000_000_000u64;
let open_at_ns = match_raft::unix_ns() + 3 * day;
let close_at_ns = Some(open_at_ns + 7 * day);
let rules = ContractRules { open_at_ns, close_at_ns, ..Default::default() };
admin.list_contract(ListContractRequest {
    contract_id: 7,
    rules: Some(rules.encode()),
    expected_revision: 0,
}).await?;
```

Once trading opens, the gateway [submits orders](./DESIGN.md#order-entry) through `order_addr`.

```rust
let mut client = OrderEntryClient::connect("http://match-1:7001").await?;
let request = OrderRequest { request_id: 1, contract_id: 7, command: command.encode() };
let mut replies = client.submit(futures::stream::iter([request])).await?.into_inner();
let reply = replies.message().await?;
```

## Tests and benchmarks

`cargo test --locked -p match-bench` runs all tests with built-in S3 and Kafka mocks and needs nothing external. The power-loss and failed-disk tests run on Linux only: they take over `fsync` in the test process, record the synced length of every file and cut off the rest when the power fails. Further checks are below. `TMPDIR` must be on a real disk:

| Check | Command |
|---|---|
| Benchmark, `--help` lists the other options | `TMPDIR=/var/tmp cargo run --release -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384` |
| Install and recover a snapshot of a million orders | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| Random faults | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| Restart and failover time | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| Real Kafka or Redpanda, at least three brokers | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html), with bucket `matching-e2e` created first | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |

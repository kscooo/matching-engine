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

## Rolling upgrades

**This release starts a new V1 baseline.** Use an empty data directory and a new S3 prefix for the first deployment. Snapshots, WALs and nodes from the previous demo are incompatible.

Set `upgrade_addr = "127.0.0.1:7004"` at the top level of the TOML file to enable the separate [UpgradeAdmin](./crates/match-api/proto/upgrade.proto) listener. It is disabled by default. Restrict it to operators and keep the Raft port private to the cluster. The example upgrades all three versions in group 1 from V1 to V2. Run the second command only after checking that every member is ready and supports the target.

```bash
grpcurl -plaintext -import-path crates/match-api/proto -proto upgrade.proto \
  -d '{"groupId":1}' 127.0.0.1:7004 exchange.v1.UpgradeAdmin/GetVersion
grpcurl -plaintext -import-path crates/match-api/proto -proto upgrade.proto \
  -d '{"groupId":1,"expectedActivationIndex":"0","target":{"engine":2,"log":2,"snapshot":2}}' \
  127.0.0.1:7004 exchange.v1.UpgradeAdmin/ActivateVersion
```

Activate each group separately. For subsequent changes, copy `current.activationIndex` into `expectedActivationIndex`. It starts at zero. Replacing binaries leaves the matching rules unchanged. Recovery may still require old snapshots and logs after activation. See [Upgrades and replay](./DESIGN.md#upgrades-and-replay).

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

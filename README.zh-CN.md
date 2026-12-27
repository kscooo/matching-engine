# 撮合

[English](./README.md) | 简体中文

用 **Rust、OpenRaft 0.10 和内存订单簿**实现的撮合引擎。合约按 Raft 组分片，成交回报写入 Kafka 或 Redpanda，行情由 Leader 以外的节点通过 gRPC 提供。项目处于早期，见[性能取舍](./DESIGN.zh-CN.md#性能取舍)。

[设计文档](./DESIGN.zh-CN.md) · [压测报告](./BENCHMARK.zh-CN.md)

## 部署

需要 Rust 1.100 以上、C 编译器和 `make`。所有节点用同一份配置，只有 `--node-id` 不同：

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

投票节点到齐后自动组成集群，重启时自动恢复。不配 `[s3]` 时没有快照备份，WAL 会持续增长。每个组还可以加 `market_data_learners`。组的投票节点目前不能靠改配置增减。

任何一个组异常停止，进程就会退出，该节点上的其他组也随之切主。可以自动重启。节点在 WAL 目录锁内完成恢复、重写和刷盘后才开始服务。盘真坏了会反复重启失败，要对重启次数告警。投票节点不能清空数据目录后再加入，它会忘记投过的票和确认过的日志。

部署到 Kubernetes 时，先按环境修改 [deploy/match.yaml](./deploy/match.yaml) 里的镜像、Kafka、S3 和磁盘。S3 权限授给 Pod 的服务账号：

```bash
docker build -t match-server .
kubectl apply -f deploy/match.yaml
```

客户端改连 `match-client`，原来的 `match` 只用于 Raft 节点发现。新清单使用 `match-config`，让旧 Pod 继续使用原配置。可选的 `ready_addr` 只供集群内部探测。所有本地组都通过 [就绪检查](./DESIGN.zh-CN.md#滚动更新时的就绪检查)，且 Pod 连续就绪 10 秒后，才继续更新下一个节点。

节点 1～3 投票，节点 4 打快照，各在一台机器上。更新时从编号最大的开始，一次换一个。磁盘要能跟着 Pod 换机器，用本地盘时，机器坏了这个节点就回不来。升级端口只在 Pod 内监听，用 `kubectl port-forward match-1 7004` 访问。

上币服务通过独立的 `admin_addr` [管理合约](./DESIGN.zh-CN.md#上币与下币)。只允许上币服务访问这个端口，省略该配置就不开管理端口。下面的合约在三天后开盘，开盘七天后下币。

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

到开盘时间后，柜台通过 `order_addr` [下单](./DESIGN.zh-CN.md#下单入口)。

```rust
let mut client = OrderEntryClient::connect("http://match-1:7001").await?;
let request = OrderRequest { request_id: 1, contract_id: 7, command: command.encode() };
let mut replies = client.submit(futures::stream::iter([request])).await?.into_inner();
let reply = replies.message().await?;
```

## 测试和压测

`cargo test --locked -p match-bench` 运行全部测试，内置 S3 和 Kafka 模拟服务，不需要外部环境。断电和磁盘故障用例只在 Linux 上运行：它们接管测试进程的 `fsync`，记下每个文件已同步的长度，断电时截掉其余部分。更多验证如下，`TMPDIR` 要指向真实磁盘：

| 验证 | 命令 |
|---|---|
| 压测，`--help` 列出其他参数 | `TMPDIR=/var/tmp cargo run --release -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384` |
| 百万挂单快照的安装和恢复 | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| 随机故障 | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| 重启与切主耗时 | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| 真实 Kafka 或 Redpanda，至少三个 broker | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html)，先建好存储桶 `matching-e2e` | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |

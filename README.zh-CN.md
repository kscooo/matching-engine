# 撮合引擎

[English](./README.md) · [设计](./DESIGN.zh-CN.md) · [压测](./BENCHMARK.zh-CN.md)

Rust 和 OpenRaft 0.10 实现的内存订单簿。按合约编号分组复制，gRPC 接单和推行情，Kafka 或 Redpanda 投递回报。

## 部署

**只能部署在隔离的内网。** 所有端口均为明文且无鉴权。

从 [部署清单](./deploy/match.yaml) 的 ConfigMap 取出 `match.toml`，修改节点地址、磁盘、Kafka 和 S3。所有节点共用配置。准备 Rust 1.100+、C 编译器和 make，每台机器用自己的节点编号。

```sh
cargo build --release -p match-server
./target/release/match-server match.toml --node-id 1
```

Kubernetes 使用 `docker build -t match-server .` 构建镜像。把可拉取的镜像地址写进清单，给服务账号授予 S3 权限，再运行 `kubectl apply -f deploy/match.yaml`。节点 1–3 投票，4 打快照。分散到四台机器，磁盘须能随 Pod 迁移。更新前确认全部就绪，按编号从大到小逐个更新，每个 Pod [连续就绪](./DESIGN.zh-CN.md#滚动更新时的就绪检查) 10 秒再继续。

`match` 仅供集群发现与转发。客户端连 `match-client`，上币服务独占可选的 `admin_addr`，通过 [ListContract](./crates/match-api/proto/contract_admin.proto) 发布计划。开盘后柜台用 [Submit](./crates/match-api/proto/order_entry.proto) 下单。运维用 `kubectl port-forward match-1 7004` 访问升级服务。

如需专用行情节点，在 `nodes` 中加入 `{ id = 5, addr = "match-5.match:7000" }`，在目标 `[[groups]]` 下设置 `market_data_learners = [5]`。用独立主机运行节点 5（示例清单改为 `replicas: 5`），订阅地址为 `match-5.match:7002`。

投票节点到齐后自动建组。任一组异常停止会退出整个进程，可自动重启并对反复失败告警。**勿清空投票节点目录后重新加入**，否则会丢失投票和已确认的日志。没有 S3 时 WAL 会持续增长。

## 测试和压测

`TMPDIR` 指向真实磁盘。限制并发，避免同时打开过多文件。默认包含模拟 S3、Kafka 和百万挂单快照。Linux 还注入刷盘失败并截掉未同步数据来模拟断电。

```sh
cargo test --locked -p match-bench -- --test-threads=4
cargo run --release -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384
MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults
MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture
```

可选环境为 [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html)（建桶 `matching-e2e`，设 `MATCH_E2E_MOTO_PORT`），或至少三个测试 broker（设 `MATCH_E2E_KAFKA_BROKERS`，运行 `cargo test -p match-bench --test cluster real_cluster -- --ignored`）。

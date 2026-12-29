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

## USDT 本位线性永续服务

`cargo build --locked --release --workspace --bins` 构建所有产品。镜像默认启动撮合，其他服务用 `--entrypoint` 选择。每条命令由独立进程管理器运行。外部入口必须提供 TLS、身份绑定、授权和限流。只向可信的服务网络开放内部接口。

1. 配置撮合及两个行情 Learner。创建单分区 `match-events`、与价格配置相同分区数的 `perp-prices`，以及按用户分片划分的 `perp-adl`。部署 etcd 和 PostgreSQL。通过管理接口上币。
2. 为下列进程分别复制各自 `crates/<服务名>/example.toml`。替换数据库、行情源、集群和监听地址。第二个价格进程改用 8511，两者共享选举前缀和价格主题。
3. 参照[柜台](crates/counter-server/DESIGN.md#deployment)、[风控和中继](crates/adl-service/DESIGN.md#deployment)及[私有网关](crates/private-gateway/DESIGN.md#configuration)准备 JSON。为三个投票节点和两个扫描副本配置相同的 risk 对象，替换所有示例令牌。启动归档、柜台、结算、选人、中继与私有网关。首次建组只对一个投票节点使用一次 `--bootstrap`。确认行情已同步、两路以上报价有效再开放交易。

```sh
target/release/bar-writer writer.toml
target/release/market-service market.toml
target/release/price-service price-a.toml
target/release/price-service price-b.toml
target/release/public-gateway public.toml
```

容器运行行情服务的示例

```sh
docker run --rm --network host --entrypoint market-service -v "$PWD/market.toml:/config.toml:ro" match-server /config.toml
```

## 压测

将 `TMPDIR` 指向真实磁盘。压测工具启动三个本地投票节点，以 JSON 输出吞吐、延迟、资源开销和各组指标。`--entry` 可选 `queue`（本地队列）、`leader`（gRPC 直连）或 `follower`（gRPC 转发）。

```sh
cargo run --release --locked -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384
```

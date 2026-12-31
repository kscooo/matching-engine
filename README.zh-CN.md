# Perp Exchange · 永续合约交易系统

[English](./README.md) · [项目进展与开源范围](#项目进展与开源范围) · [代码目录](./DESIGN.zh-CN.md#代码目录) · [系统设计](./DESIGN.zh-CN.md) · [部署](#部署)

Perp Exchange 是一个 **USDT 本位线性永续合约交易系统**，覆盖委托受理、订单撮合、资金结算、行情分发和强平处置。

## 项目进展与开源范围

我们正在将原有系统逐个模块移植到 Rust，当前目标是完成永续合约交易系统的重写，后续计划逐步支持统一账户。确定性模拟测试（DST）也在开发中，用于复现并发和故障场景。

**我们有意将端到端测试（E2E）和压测用例保留为闭源。** 这些用例凝聚了我们在交易正确性、故障恢复和性能验证方面的经验，是项目的核心竞争力之一。

本仓库公开合约交易所需的保证金检查、强平和自动减仓（ADL）逻辑。资金账户、链上充提、平台风控和做市等系统不会开源。

如需获取全部模块的源代码，请在 [GitHub Issues](https://github.com/kscooo/perp-exchange/issues) 中与我们联系。

## 从下单到结算

柜台按**用户**分片，撮合按**合约**分片。两者都使用 OpenRaft。柜台复制资金和仓位的变更结果，撮合复制有序指令，各副本按相同顺序执行以保持订单簿一致。

1. [柜台](./crates/counter/DESIGN.zh-CN.md)检查保证金和持仓限制，冻结所需资金。委托提交到柜台日志后，柜台才向撮合引擎发单。
2. [撮合引擎](./DESIGN.zh-CN.md#订单簿)按价格优先、同价时间优先撮合，经 Kafka 或 Redpanda 投递[执行回报](./crates/matching/protocol/proto/events.proto)。
3. 结算服务将每笔成交分别记入买卖双方的账户，更新持仓和手续费，释放对应的冻结资金。[私有 WebSocket](./crates/push/private/DESIGN.zh-CN.md) 向用户推送本人的账户变化。
4. 订单结束后，[历史服务](./crates/history/DESIGN.zh-CN.md)归档终态和逐笔成交。柜台查询时合并已归档和待归档的订单。

**柜台受理、撮合执行、结算入账是三个不同的时点。** [委托回执](./crates/counter/DESIGN.zh-CN.md#受理与对账)可以查到发单状态和对应的结算回报序号。

当前[合约规格](./crates/counter/margin/DESIGN.zh-CN.md)按整数 USDT/BTC 报价，每张代表 0.001 BTC。柜台以微 USDT 记账，默认杠杆取 10 倍与首档上限的较小值。启用风控后，用户可[按合约调整杠杆](./crates/counter/DESIGN.zh-CN.md#杠杆)。

## 行情与风控

| 组件 | 职责 |
|---|---|
| [行情服务](./crates/market/depth/DESIGN.zh-CN.md)与[公有 WebSocket](./crates/push/public/DESIGN.zh-CN.md) | 用快照和增量重建订单簿，推送深度、成交和 24 小时行情，提供[历史 K 线](./crates/market/kline/DESIGN.zh-CN.md)查询。 |
| [指数价与标记价](./crates/market/price/DESIGN.zh-CN.md) | 过滤多家交易所的异常现货报价，加权计算指数价，再叠加平滑后的本所基差得到标记价。 |
| [保证金](./crates/counter/margin/DESIGN.zh-CN.md)与[强平](./crates/counter/risk/DESIGN.zh-CN.md) | 扫描副本监测逐仓和全仓风险。柜台 Leader 复核后，按风险状态撤单、阶梯减仓或将剩余仓位移交系统账户。 |
| [保险基金](./crates/counter/risk/DESIGN.zh-CN.md#柜台执行与基金)与[自动减仓（ADL）](./crates/adl/DESIGN.zh-CN.md) | 保险基金承担系统接管后的平仓亏损。可用资金不足时，ADL 对符合条件的对手方排序，柜台跨分片完成减仓和平账。 |

标记价过期或不可用时，柜台暂停受理会增加相关账户风险的委托，同时暂停新的强平决策。撤单和已有回报的结算继续进行。

## 部署

**内部服务只部署在受信任的网络中。** 撮合端口使用明文且无鉴权。外部入口须提供 TLS、身份认证、授权和限流。

准备 Rust 1.100+、C 编译器和 make。在仓库根目录构建全部可执行程序。

```sh
cargo build --locked --release --workspace --bins
```

### 交易系统服务

准备 Kafka 或 Redpanda、etcd 和 PostgreSQL。`match-events` 和各片的 `counter-0`、`counter-1` 各用一个分区，`perp-prices` 的分区数与价格服务配置一致，`perp-adl` 每个用户分片对应一个分区。为[订单归档](./crates/history/DESIGN.zh-CN.md)单独建主题，每个柜台分片一个分区。按[撮合回报要求](./DESIGN.zh-CN.md#回报与行情)配置副本。

下列命令分别启动 [K 线落库](./crates/market/kline/example.toml)、[行情](./crates/market/depth/example.toml)、两个[价格](./crates/market/price/example.toml)实例和[公有网关](./crates/push/public/example.toml)。各进程独立运行。两个价格实例共用同一份合约配置和计算参数。

1. 启动带两个行情 Learner 的[撮合集群](#撮合集群)，按[上币流程](./crates/admin/DESIGN.zh-CN.md)调用 `ListContract` 发布合约计划。各服务使用一致的合约编号和交易时间。启用资金费时，撮合的 `rules.funding` 和柜台使用同一初始计划。后续[在线改周期](crates/admin/DESIGN.zh-CN.md#在线调整资金费周期)调用 `ContractAdmin.SetFundingInterval`，保留柜台配置。
2. 将上面链接的四份 `example.toml` 分别复制为下列命令中的配置文件。替换数据库、行情源、集群和监听地址。第二个价格进程改用 8511，两者共享选举前缀和价格主题。
3. 参照[柜台](crates/counter/DESIGN.md#deployment)、[风控和 ADL](crates/adl/DESIGN.md#deployment)及[私有网关](crates/push/private/DESIGN.md#configuration)准备 JSON。为三个投票节点和两个扫描副本配置相同的 risk 对象，按[资金费与下币清算](crates/counter/DESIGN.zh-CN.md#资金费与下币清算)配置 clearing 和首期时间，替换所有示例令牌。启动归档、柜台、每片一个 `counter-settle`、`adl-service` 与私有网关。首次建组只对一个投票节点使用一次 `--bootstrap`。确认行情已同步、两路以上报价有效再开放交易。

```sh
target/release/bar-writer writer.toml
target/release/market-service market.toml
target/release/price-service price-a.toml
target/release/price-service price-b.toml
target/release/public-gateway public.toml
```

以合约 1 为例，用 `GET /summary/1` 查看[行情就绪状态](./crates/market/depth/DESIGN.zh-CN.md#查询)。向各柜台分片的 Leader 请求 `GET /status/{shard}?consistent=true`，核对分片状态。

### 撮合集群

[Kubernetes 清单](./deploy/match.yaml)只部署撮合集群。直接运行时，从 ConfigMap 取出 `match.toml`，配置节点地址、磁盘、Kafka 和 S3。所有节点共用配置文件，启动时传入各自的节点编号。

```sh
target/release/match-server match.toml --node-id 1
```

示例中节点 1–3 投票，节点 4 负责快照。要接入行情示例中的两路数据源，在 `nodes` 中加入节点 5、6，在目标组设置 `market_data_learners = [5, 6]`，将副本数改为 6。沿用清单中的地址格式，例如节点 5 的复制地址为 `match-5.match:7000`，行情订阅地址为 `match-5.match:7002`。

`match` 仅供集群发现与转发。柜台经 `match-client` 调用 [Submit](./crates/matching/protocol/proto/order_entry.proto)。仅向授权服务开放 `admin_addr`。运维可用 `kubectl port-forward match-1 7004` 访问升级服务。

投票节点到齐后自动建组。任一组异常停止会退出整个进程，可自动重启并对反复失败告警。**勿清空投票节点目录后重新加入**，否则会丢失投票和已确认的日志。没有 S3 时撮合 WAL 会持续增长。

### 容器与滚动更新

使用 `docker build -t match-server .` 构建镜像。镜像包含全部服务，默认启动 `match-server`。其他服务可用 `--entrypoint` 指定。

```sh
docker run --rm --network host --entrypoint market-service -v "$PWD/market.toml:/config.toml:ro" match-server /config.toml
```

在 Kubernetes 清单中设置撮合副本数和可拉取的镜像地址，给服务账号授予 S3 权限，再运行 `kubectl apply -f deploy/match.yaml`。各节点分散到不同主机，磁盘须能随 Pod 迁移。更新前确认全部就绪，按编号从大到小逐个更新，每个 Pod [连续就绪](./DESIGN.zh-CN.md#滚动更新时的就绪检查) 10 秒再继续。

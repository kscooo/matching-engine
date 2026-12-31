# 永续合约交易系统设计

[English](./DESIGN.md) · [部署](./README.zh-CN.md)

## 代码目录

`crates/` 以柜台、撮合和行情为三个核心域。目录按职责划分，`cargo build -p` 使用各 `Cargo.toml` 中的包名。一个包可以生成多个独立进程。

| 目录 | 代码职责 | 可执行程序 |
|---|---|---|
| [counter/](crates/counter/DESIGN.zh-CN.md) | 账户、委托和持仓。`margin/` 计算保证金，`risk/` 负责强平决策，`settlement/` 启动成交结算。资金费和下币清算由柜台执行 | `counter-server`、`counter-settle` |
| [matching/](crates/matching/) | `core/` 维护订单簿，`raft/` 负责复制和恢复，`protocol/` 供柜台、撮合和行情共用 gRPC 接口和回报编码 | `match-server` |
| [market/](crates/market/DESIGN.zh-CN.md) | 根包 `market-core` 共享行情聚合规则。`depth/` 重建盘口并提供实时查询，`kline/` 写入分钟线，`price/` 计算指数价和标记价，`price/protocol/` 定义价格流 | `market-service`、`bar-writer`、`price-service` |
| [push/](crates/push/DESIGN.zh-CN.md) | `public/` 按合约分发行情，`private/` 按已认证用户分发柜台变更 | `public-gateway`、`private-gateway` |
| [history/](crates/history/DESIGN.zh-CN.md) | 归档终态订单和关联成交，提供历史读取和归档水位 | `counter-archive` |
| [admin/](crates/admin/DESIGN.zh-CN.md) | 记录上币、改期、下币的协作流程 | 外部管理端发起 |
| [adl/](crates/adl/DESIGN.zh-CN.md) | 按合约跨分片选人，投递任务与回执。柜台负责记账 | `adl-service` |

[柜台清单](crates/counter/Cargo.toml)将[结算](crates/counter/settlement/main.rs)和[历史服务](crates/history/main.rs)注册为独立二进制目标。`cargo build --locked -p counter-server --bins` 同时构建柜台、结算和历史服务。

## USDT 线性永续链路

[柜台](crates/counter/DESIGN.zh-CN.md)按用户分片，对受理、冻结和结算负责。[保证金](crates/counter/margin/DESIGN.zh-CN.md)由柜台和[扫描副本](crates/counter/risk/DESIGN.zh-CN.md)共用。二者独立订阅[价格流](crates/market/price/protocol/DESIGN.zh-CN.md)。[价格服务](crates/market/price/DESIGN.zh-CN.md)用现货指数与本地盘口计算标记。价格不足时暂停风险增加与新的强平触发，既有回报继续入账。

[行情](crates/market/depth/DESIGN.zh-CN.md)从 Learner 恢复快照与增量。[聚合规则](crates/market/DESIGN.zh-CN.md)同时供实时查询和[异步落库](crates/market/kline/DESIGN.zh-CN.md)使用。[公推](crates/push/public/DESIGN.zh-CN.md)只发布公开数据。[私推](crates/push/private/DESIGN.zh-CN.md)按授权用户传递账户变化。接管和[自动减仓](crates/adl/DESIGN.zh-CN.md)属于内部账务，不写入公开成交。

柜台结算与 ADL 消费端均禁用自动提交、自动存储位点和自动建主题。[adl-service](crates/adl/DESIGN.zh-CN.md#部署) 提供选人接口，在分区 Leader 可见后加入同一个投递消费组。柜台结算遇到主题或分区暂不可见时最多重试 30 秒，其他接收错误直接上报。结算消费组在唯一的分区可见前加入时，可能没有报错却拿到空分配。结算进程默认每秒刷新主题元数据，分区可见后重新分配。显式配置的 `topic.metadata.refresh.interval.ms` 优先。只有业务完成后才请求提交位点。分片应用位置、撮合事件号、深度更新号、价格任期与 Kafka 位点分别验证。

结算进程每两秒检查一次本地分配。遇到空分配时查询消费组，协调器确认组已稳定、只有一个成员且本地复查仍为空时，退出再订阅。这可以修复建分区期间各 broker 元数据不一致导致的空分配，多成员组中的待机进程不会触发这一操作。恢复需要查询消费组的权限。查询失败时记录错误并继续消费。该操作不推进位点。

## 架构与复制

```mermaid
flowchart LR
    A[外部管理端] -->|ContractAdmin| V["3 个投票节点，1 个 Leader"]
    A -->|交易时间| G[柜台] -->|Submit| V
    A -->|交易时间| D[行情服务]
    V -->|Leader 投递回报| Q[(Kafka / Redpanda)]
    Q -->|结算| G
    G -->|账户变更| I[私有推送]
    G -->|终态订单经 Kafka 投递| H[历史服务]
    D -->|深度、成交、K 线| P[公有推送]
    X[价格服务] -->|指数价、标记价| P
    V -->|日志| S[快照节点] -->|快照| B[(S3)] -->|恢复| V
    V -->|日志| M[专用行情节点] -->|gRPC| D
    M -->|gRPC| U[做市商]
```

每组共用队列、日志、投递水位和快照。各合约独立维护订单簿、订单号和事件序列。组号唯一，合约编号段不能重叠，启动后不能改。配置文件不能增减已有组的投票成员。

Leader 复制输入指令及时间。各副本按提交顺序执行，撮合不读本机时钟和配置，不用浮点数或哈希表遍历顺序。回报与行情用同一批次时间，合约时间不倒退，同一时刻按序号排序。投票节点须对时。两类 Learner 均不投票，不可提升为投票节点。

## 下单入口

入口负责鉴权和授权。柜台负责资金、持仓、`reduce_only` 和分配合约内唯一的订单号。任一承载合约的节点可接收 [Submit](./crates/matching/protocol/proto/order_entry.proto) 并转发给 Leader。同一条流同一合约按发送顺序入队，切主时可部分执行且顺序不再保证。每个请求回一次，按 `request_id` 对应，最多 8,192 笔在途。

只对可信柜台开放下单流。柜台验证只减仓方向和剩余量，限价与市价命令的字段 8、改单的字段 5 传递 `reduce_only`。撮合仅据此放宽最小数量至一个步长、豁免最小名义额。改单从原单继承，外部客户不能切换。旧命令缺省为 false。先统一升级撮合副本再启用新柜台，避免同一日志在不同版本上产生不同结果。详见[柜台](crates/counter/DESIGN.zh-CN.md#开仓预检与只减仓)。

每组队列默认 8,192 笔，每批每合约写一条日志。新单或改单排队超过 5 秒就超时。撮合不自动重试。

| 回包 | 柜台处理 |
|---|---|
| `Executed` | 已执行，`reject_reason` 非零表示业务拒绝 |
| `OUTCOME_UNKNOWN` 或断流未收到回包 | 按合约和订单号核对回报，至少查到已知的 `last_seq`。仍需委托才原样重试 |
| `NO_LEADER`、`BUSY`、`QUEUE_TIMEOUT`、`DOWNSTREAM_LAGGING` | 未执行，稍后原样重发 |
| `CONTRACT_NOT_LISTED` | 检查交易时间、路由与副本进度 |
| `INVALID_REQUEST`、`FUTURE_TIMESTAMP` | 修正请求或时钟。新单 Unix 纳秒时间最多超前 5 秒 |

订单时间比合约最新分钟早超过 10 分钟返回 `StaleOrder`。簿上或最近 10 分钟内出现的订单号返回 `DuplicateOrderId`，业务拒绝也可能占号。两种拒绝都不能说明原单结果。

### 线性永续委托

USDT 本位线性永续的客户订单号、仓位约束、手续费和结算由柜台负责。撮合使用合约规定的整数价格和数量单位，报价精度和每手乘数由合约规格确定。订单流以 `request_id` 配对应答。每条转发链路只在待答映射的键上保存该编号，另记请求是否可能已发出，以便断流时区分结果未知和确定未发送。

[Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint)、[Bybit](https://bybit-exchange.github.io/docs/v5/order/create-order)、[OKX](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order) 与 [Binance](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade) 对客户订单号的格式与唯一性约束各异。客户订单号、撮合订单号和流内请求号各有作用域。市价保护取对侧最优报价为基准，按更严格的保护价执行 IOC。与 [OKX 的改量口径](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-amend-order)一致，新总量含已成交部分。本系统同价减量保序，改单拒绝保留原单。

## 上币与下币

[管理端](crates/admin/DESIGN.zh-CN.md)协调合约编号和交易时间。撮合执行交易窗口检查和到期撤单，柜台消费到最后一笔撤单回报后再清算剩余仓位。资金费由撮合按合约发起，各片独立入账。管理端可[在线调整结算周期](crates/admin/DESIGN.zh-CN.md#在线调整资金费周期)。

## 订单簿

同价 FIFO，撤单 O(1)。价格用 `i64`，数量用 `u64`，中间值用 `u128`。上币时设置 [ContractRules](./crates/matching/core/src/types.rs)。

- 市价单按 IOC 执行。用对手最优价和滑点计算保护价，买向下、卖向上对齐 tick，再与 `price_limit` 取更严格者。对侧为空则拒绝。
- 自成交撤自己的挂单，吃单继续。FOK 默认最多检查限价内 1,000 笔，自己的挂单占名额但不计成交量。每人双边合计默认限挂 500 笔，可按用户覆盖。满额仍可吃单、改单，部分成交的 GTC 撤余量。
- 改单数量包含已成交量。不大于已成交量就撤余量。同价不加量保留优先级，改价或加量排队尾，可立即成交，PostOnly 会穿价则拒绝。拒绝保留原单。先发 `OrderAmended` 再发成交，旧改单晚到会覆盖新改单。

## 回报与行情

Leader 将同一份有序[回报](./crates/matching/protocol/proto/events.proto)至少一次写入 `kafka.topic` 和每个 `kafka.counter_topics` 的 0 分区。后者按柜台分片号配置，名称均须唯一。生产者等待所有副本的 Kafka 写入确认才推进公共投递水位。消费者各有独立位点，任何柜台的结算进度都不参与水位确认。部分写入失败会重发已到达的副本。`match_api::EventBatch::decode` 解码后按合约 `seq` 去重，跳号停消费并报警。单条消息最多 900,000 字节，每组最多 5 条在途。新会话首条单独确认，失败重建会话，从连续确认水位后补发。未确认积压达 1 GiB 拒新单和改单，仍可撤单，达 2 GiB 暂停应用日志。

至少 3 副本，`min.insync.replicas=2`，禁止压实、落后副本选主和 Redpanda 写缓存。生产者强制幂等、`enable.gapless.guarantee=true` 和 `message.timeout.ms=0`。

向 Leader 请求[行情](./crates/matching/protocol/proto/market_data.proto)会收到 `UNAVAILABLE`，请改连非 Leader 节点。先 `Subscribe`，再 `GetDepth`，丢弃全量已含的增量。按推送的绝对数量和笔数覆盖价位，零笔删除。内部 `SubscribeFills` 先给起点，再推送含双方 ID 的成交，断档从 MQ 补。

安装快照、升主、关闭或积压满额（默认 65,536 条）时，服务端以 `ABORTED` 结束订阅。跳号或断流后需重新订阅并对齐。与 Leader 失联未必断流，须监控落后量。做市商可用专用行情节点，避开打快照的停顿。

## 升级与重放

先备后主。运维通过 [GetVersions](./crates/matching/protocol/proto/upgrade.proto) 核对全员就绪和版本上限，再用 `ActivateAllGroups` 逐组提交，可原样重试。当前仅支持 V1，禁止降级。快照保存版本和激活位置。回滚期结束且所有组仅凭激活后的快照和 WAL 即可恢复，才可移除旧规则。

新版须能读取已有[快照](./crates/matching/raft/src/storage/snapshot.rs)。MessagePack 正文按字段名编码，新增字段用 `Option` 或 `#[serde(default)]`。`bincode` 头部按位置编码，若改布局，须保留旧格式的解码逻辑。

### 滚动更新时的就绪检查

`GET /ready` 在一秒内并发检查所有本地组。Leader 用 ReadIndex 确认多数派，本机刷盘和执行须覆盖该读位置。核对任期、投票、Leader 和已提交的角色。非 Leader 最近一秒须收到复制请求。全部通过返回 200，空节点、组停止、超时或失败返回 503。

### 快照与重启

仅 Snapshot Learner 构建快照。有新日志且新增 WAL 达 128 MiB 或距上次请求满 5 分钟时冻结订单簿、计划和未确认回报。解码比对一致后落盘，按 ETag 条件写入 S3 的 `<prefix>/market-<group_id>.snapshot`。每集群独立前缀。其余节点每 5 秒检查，需读和列桶权限。校验和、组、日志和成员等匹配才落盘采用。S3 故障期间继续撮合。

启动先锁住 WAL 目录，修复不完整尾记录，重写保留段并刷盘，同步目录并完成遗留清理，失败拒绝启动。持锁到关闭。重放本地快照之后的 WAL。清理后缺少可用快照则尝试与日志吻合的 S3 快照，无法恢复须从健康副本重新同步。运行中落后可由 Leader 传快照，大簿需评估安装超时（默认 5 秒）。

### WAL 清理

各组监听本地快照持久化进度，关闭构建后自动清理，手动触发 `purge_log`，自行保留快照覆盖的末尾 100 条。安装快照与启动时必要的清理由 OpenRaft 处理。复制仍在读取目标日志时可推迟清理。

每段默认 128 MiB。按两段的末尾索引分批，等 `purged` 到达目标再留 50 毫秒处理交易。空闲时同一快照也能清完积压。刷盘线程先持久化清理记录，再删段并同步目录。回调可能早于删除完成，须等线程完成，出错即停组。

监控[每组指标](./crates/matching/raft/src/metrics.rs)、水位、WAL、可用空间和恢复点。若目标云盘上单批阻塞仍影响订单延迟，再评估让 `chunked-wal` 独立线程删段，须保证重启补删、目录锁和错误上报。

# 订单终态归档与查询

[English](DESIGN.md) · [柜台](../counter/DESIGN.zh-CN.md) · [归档进程](main.rs) · [启动配置](../counter/DESIGN.md#deployment)

`counter-archive` 负责订阅终态、写入 SQLite、提供归档水位和历史读取。[柜台](../counter/src/service.rs)负责合并冷热数据。[归档协议与校验](../counter/src/archive.rs)和[订单记录](../counter/src/ledger.rs)由两端共用。

## 业务依据

2026-12-30 复核单向净仓永续。日期为客户端提交日和更新日志最近可见日期，未标注的接口页修订日无法确认。公开资料说明历史记录语义，以下 Kafka、Raft 和数据库协议由本系统的恢复要求决定。

| 产品与来源 | 字段取舍 |
|---|---|
| Hyperliquid 永续 [Info](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)、[资金流水](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals)、[Python SDK 8d8e554，12-03](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/info.py#L230-L273) | 区分 `historicalOrders`、`userFillsByTime` 和 `userFunding`。按 `aggregateByTime=false` 的粒度保留每笔 `oid` 对应的 `sz`、`fee` 与 `closedPnl`。仅借鉴永续订单语义。 |
| Bybit V5 UTA linear [订单](https://bybit-exchange.github.io/docs/v5/order/order-list)、[执行](https://bybit-exchange.github.io/docs/v5/order/execution)、[流水](https://bybit-exchange.github.io/docs/v5/account/transaction-log)、[pybit 6ca5c9a，12-28](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_v5_position.py#L225-L248)、[更新 12-29](https://bybit-exchange.github.io/docs/changelog/v5) | `orderStatus` 和 `cumExecQty` 在订单上，`execQty`、`execFee`、`isMaker` 在单笔上。多笔执行可能同毫秒，按序号翻页。 |
| OKX V5 SWAP 净仓 [订单、成交与账单](https://www.okx.com/docs-v5/en/)、[官方 Agent Trade Kit 7abe885，12-17](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/core/src/tools/contract-trade.ts#L242-L355)、[更新 12-22](https://www.okx.com/docs-v5/log_en/) | `orders-history` 区分已成交和已撤，撤单可能有成交。保留 `fills-history` 对应的逐笔数量、费用和盈亏。账单有单独的资金费收支类型。 |
| Binance USDⓈ-M 单向仓 [交易](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade)、[收益](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account)、[Python connector 4a34b44，12-17](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/api/trade_api.py#L102-L244)、[更新 12-03](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/change-log) | `/fapi/v1/allOrders` 含活动单，归档只取本地终态。`userTrades` 中的 `commission`、`realizedPnl` 随成交入库，`income` 中的资金费归独立账变。 |

## 归档范围

只有柜台已受理且已提交结束的订单生成 `Terminal`。成交完毕、撤余、拒单和明确未发沿用 `end`，撮合结束序号写入 `seq`，本地未发为 null。保留 `order` 的最后有效条款、累计 `filled` 和按合约序号排列的全部 `fills`，每笔保留时间、maker 标志、价量、实际手续费和已实现盈亏，沿用[柜台计量单位](../counter/DESIGN.zh-CN.md#受理与对账)。恢复时直接取账本原值。仍活动的部分成交留在账户。强平或系统账户发出的真实 IOC 同样归档。资金费、直接接管、保险基金调拨、ADL 转移、下币残仓结清只更新原账本、风控或清算进度和私推，均不分配终态序号。下币撤单照常归档。此库不能代替完整资金流水。

## 投递和清理

分片内 `push_id` 从 1 连续递增，类型为 u64，每张订单至多一条，受本片 48 位订单序号限制。与合约序号、Raft 日志位置和 Kafka offset 分开。活动单和回执保留原结构。已应用的 `hot` 覆盖 `(archived,pushed]`，随 WAL 和快照恢复。

1. Leader 通过 ReadIndex 后从 `archived+1` 逐条发送。专用主题按分片号指定分区，键为 UTF-8 集群名，值为一个完整的 `Terminal` JSON。[生产者](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html)开启幂等和 `acks=all`，以 `message.timeout.ms=0` 避免本地投递超时与在途确认相撞。Kafka 写入成功只推进进程内游标。每片最多领先确认 1024 条。仅在已发送到窗口末尾且仍有未确认记录时开始计时，归档水位 5 秒未推进则从已确认前缀之后重发。等待主题、等待首条写入及空闲时间不计入确认超时。切主、重启或投递失败从已确认前缀恢复。旧任期尾包与重放可重复，首次投递顺序由分片内序号确定。
2. [主题元数据传播需要时间](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html)。`counter-archive` 入组前[查询指定主题](https://docs.rs/rdkafka/0.40.0/rdkafka/consumer/trait.Consumer.html#method.fetch_metadata)，核对每片一个分区。再[读取每个分区的高低水位](https://docs.rs/rdkafka/0.40.0/rdkafka/consumer/trait.Consumer.html#method.fetch_watermarks)，确认分区 Leader 可响应查询。探测不推进消费偏移。分区尚未就绪时沿用原消费重试，查询服务保持可用，热数据等待冷库确认。按组订阅，关闭自动提交和自动保存偏移，无有效偏移时从最早可读处恢复。核对集群、分区、用户路由、订单编号、终态和成交合计。SQLite 使用 [WAL](https://www.sqlite.org/wal.html)、FULL 和立即写事务。同一事务按 `(shard,push_id)` 写入终态并推进 `progress.through`。解码后内容相同的重放幂等，冲突禁止覆盖。遇缺口先持久化后续行，不对查询和确认开放，也不越过缺口提交偏移。补齐时顺序推进到第一处缺口为止。仅在事务提交且本片无缺口后同步[提交该分区下一偏移](https://docs.rs/rdkafka/latest/rdkafka/consumer/trait.Consumer.html#method.commit_message)。数据库写失败、冲突、解码失败或提交结果不明时从已提交偏移重新入组。重平衡期间在途重复仍由同一主键和事务串行化。持续冲突须停下核对数据源，禁止直接跳过。
3. Leader 独立读取 `GET /watermark/{shard}?after=A`。归档库从连续前缀中取 A 后至多 100 行，返回集群、分片数、分片、起止位置和内容摘要。将每条按当前结构重新编码为 JSON 后计算 SHA-256，再按序拼接这些定长摘要计算 SHA-256。柜台核对范围和相同热行的摘要后提交 `Input::Archive`。试算验证起点等于当前 `archived`，终点不超过已应用的 `pushed`。只有 Raft 提交并应用该变更才推进 `archived` 并清理对应热行。任一服务失联都不能用 Kafka 水位替代此确认。

## 分页查询

可信调用方在柜台 Leader 请求 `GET /history/42?limit=50`。首屏在 ReadIndex 后固定 `through=pushed`，返回 `shard,through,items,next`。续页携带同一个 `through` 和上一页的 `next` 作为排他 `after`，直到 `next=null`。每页 1 至 100 条，默认 100，按本片序号升序。每次在同一读锁内读取分界和复制本页所需热行，释放锁后查 `(after,min(archived,through)]` 的冷行，再接上分界后的热行。跨页可以迁移或切主，新增订单留给下次查询。非法范围返回 422，无法确认完整前缀或无主时返回 503，重试原游标。归档库原 `GET /history/{shard}/{user}?through=N&after=M` 仍返回数组，支持 `limit` 和 `x-archive-more` 响应头。柜台额外传入 `cluster,shards` 校验路由。

## 升级和恢复

停旧写入方，记录各片水位，备份柜台及对应历史库。为该集群预建独立主题，每片一个分区，副本 3、最小同步副本 2，禁用压缩清理与非同步副本选主。生产者、主题、broker、复制和消费的消息大小上限须覆盖包含所有成交的最大单笔 JSON 及协议开销。过大记录会阻塞本片，调整限制后重放。限制主题写权限和归档读接口的访问范围。保留期应覆盖故障和备份恢复窗口。

先用新配置启动一个归档进程。旧表没有集群标识，首次绑定前须核对归属。迁移事务逐行检查主键、用户和订单内容，按片从 1 重建连续前缀，保留旧 JSON，兼容末尾可选费率和溢价缺失。恢复的冷库至少要覆盖已淘汰的前缀。核实后按[配置示例](../counter/DESIGN.md#deployment)同时升级柜台，保留集群名、分片数和原数据目录，去掉旧 `POST /terminal` 通路。每库固定一个消费组，同组进程须在同一主机共享同一本地 SQLite 文件，使用不同监听地址。归档地址指向其可用读端。禁止同组各写独立库或通过网络文件系统共享 WAL。持续监测 `pushed-archived`、消费积压和热区容量。已淘汰记录需要依赖独立备份及仍在保留期内的 Kafka 历史恢复，必要时停止消费组并回退偏移，不能从空库接续旧偏移。

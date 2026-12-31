# USDT 线性永续柜台

[English](DESIGN.md) · [计量与保证金](margin/DESIGN.zh-CN.md) · [私有网关](../push/private/DESIGN.zh-CN.md)

启用 `risk` 后采用[逐仓与全仓风险规则](risk/DESIGN.zh-CN.md)及[跨片 ADL](../adl/DESIGN.zh-CN.md)。账户快照增加 `risk`，锁仅展示范围。内部转移在私推中提供实结价量和盈亏。以下为基础模式。

## 服务边界

撮合按合约排序和复制指令。柜台按 `user_id % shards` 确定用户唯一写入组，每个组提交试算后的结果。撮合回报决定成交事实，柜台决定能否受理委托、冻结多少以及如何记账。用户资金入口、柜台、归档库、撮合与 Raft 节点均位于可信服务网络。必须在入口完成身份绑定、授权和限流，禁止把内部端口暴露给用户。只有资金服务可调用入金，订单服务只能代已认证的账户提交交易操作。网络层应限制对等 RPC、归档写入和结算投递的调用方，并提供传输保护。集群指纹用于识别误连。

### 业务依据

核对范围为单向净仓的 USDT 线性永续。Hyperliquid 用于比较永续语义，其抵押资产不用于本系统计量。下列链接分别指向公开协议和固定版本的客户端源码。公开页面随交易所更新，SDK 只用于核对字段和调用方式。

* Hyperliquid 的 `cloid` 为可选十六进制 128 位标识，委托更新和逐笔成交可独立订阅，首次数据可能含快照。[Exchange](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint) [Subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) [Python SDK 类型](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/utils/types.py) [委托构造](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/exchange.py)
* Bybit V5 的受理、订单和执行分开。撤单与成交相遇时可能重复收到 Filled。`orderLinkId` 对应客户关联键，`execQty`、`execFee` 属单笔，`cumExecQty` 属订单。[下单](https://bybit-exchange.github.io/docs/v5/order/create-order) [改单](https://bybit-exchange.github.io/docs/v5/order/amend-order) [订单流](https://bybit-exchange.github.io/docs/v5/websocket/private/order) [执行流](https://bybit-exchange.github.io/docs/v5/websocket/private/execution) [pybit](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/unified_trading.py)
* OKX V5 SWAP 净仓使用带符号的数量。`newSz` 代表新总量，`fillSz` 与 `accFillSz` 分别表示单笔和累计。若新总量不超过已成交量，OKX 可将余单结束为完全成交。[V5 交易及仓位](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-amend-order) [官方 SWAP 客户端](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/cli/src/commands/swap.ts)
* Binance USDⓈ-M 的 `newClientOrderId` 在活动委托中唯一，单向仓可用 `reduceOnly`。部分成交后修改到 `quantity <= executedQty` 会撤单。柜台遵循现有撮合的撤余量语义，保留原总量、累计和撤单原因。[Trade API](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade) [Python connector](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/api/trade_api.py)
* 模式、杠杆和标记价会影响保证金及预计强平价。资金费率有独立的周期和来源。[保证金](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/margining) [强平](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/liquidations) [资金费](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding) [Bybit 仓位](https://bybit-exchange.github.io/docs/v5/position) [Bybit 行情](https://bybit-exchange.github.io/docs/v5/market/tickers)

使用 USDT、固定 10 倍初始杠杆和带符号的净仓。启用风控时可按合约切换逐仓。没有双向仓索引、币种选择、借贷余额、交割日、可选杠杆或多套客户端订单标识。柜台处理订单冻结、逐笔手续费和已实现盈亏，按配置处理资金费和下币清算。风险阈值按当前仓位和标记价重算，不持久化预计强平价。

## 受理与对账

内部客户端以 `POST /write` 发送 JSON。例中价格为整数 USDT/BTC，`qty` 为张数，一张 0.001 BTC。金额使用有符号 64 位微 USDT，纳秒均指 Unix 时间。ID、应用位置和序号按整数读写，客户端需无损处理 64 位数。正的 `user_id` 小于 2⁶²，正的 `client_id` 小于 2⁶³。`contract_id` 为正 `u32`，`shard` 为从零开始的 `u16`。

```json
{"user_id":42,"client_id":1,"action":{"Deposit":{"amount":10000000000}}}
```
```json
{"user_id":42,"client_id":2,"action":{"Place":{"contract_id":1,"side":"Bid","kind":{"Limit":"Gtc"},"price":60000,"qty":10,"reduce_only":false}}}
```

| 字段 | 来源和用途 |
|---|---|
| `user_id`、`client_id` | 可信入口按用户为每次入金、下单、撤单或改单分配业务键。相同键和相同动作返回原始受理位置及最新回执。已受理的键永久保留摘要，冲突返回 422。未通过受理校验的请求不占键 |
| `order_id` | 柜台分配，分片号占高 16 位，本片单调序号占低 48 位。撤改单必须引用该用户活动单的编号。每个撮合市场只允许一个柜台编号域 |
| `kind`、`price`、`side` | `Limit` 接受撮合已有的 Gtc、Ioc、Fok、PostOnly。`{"Market":100}` 表示从对手最优价出发的 100 bp 滑点，按 IOC 执行，仍需绝对保护价。Bid 最高买价，Ask 最低卖价。价格偏离标记价不得超过 20% |
| `qty`、`reduce_only` | 委托总张数，必须为正。只减仓必须与净仓反向，将已有减仓单和在途改量占用一并扣除，超额拒绝。反向开仓前先平旧仓。单用户最多 500 个活动委托 |
| `Amend`、`Cancel` | 前者传 `order_id, price, qty`，后者只传 `order_id`。只有已挂单可以改，原单与新单按较大冻结额预占，成交按回报顺序生效。只挂单改价穿盘拒绝后原单继续有效。同价减量是否保留优先级由撮合决定 |
| `shard`、`log_index` | 柜台受理组与该批次的日志位置。`GET /account/42?shard=0&min_index=20&timeout_ms=1500` 在本地副本等待应用，超时返回 504，最长等待 10 秒。普通读允许滞后，`consistent=true` 在 Leader 执行 ReadIndex |
| `receipt` | `delivery` 记录本地完成、待发、发出中、结果未知、可重试、明确未发或撮合回包。`Executed` 的日志位置、截至序号、成交次数与拒绝原因来自撮合。`settled_seq` 是该请求被回报确认的位置。订单后续变化查活动单与终态。用 `client_id` 查询回执。503 或断流后使用原键及原动作重试 |

账本的 `available` 可用于新业务，`frozen` 为全部在途及活动单占用，`positions` 按合约保存净张数、未平成本和已交保证金。`fees`、`realized` 是累计手续费及已实现盈亏，已反映在可用资金中。初始冻结以买入保护价或卖出合约硬上限为最坏成交价，留足初始保证金与 taker 费。所有市场参与者须遵守同一硬上限。开仓及首次投递前复核已有仓位净浮亏。成交释放对应冻结，将成交保证金移入仓位，平仓按比例返还保证金并结转盈亏。手续费在本片同一结果内贷记专用系统账户。

### 平仓保护

2026-12-30 核对。Hyperliquid 的逐仓按资产隔离，Bybit V5 的 USDT 永续在开仓成本中预估平仓费，OKX V5 逐仓有穿仓补偿，Binance USDⓈ-M 对负余额处理设有条件。客户端只核对 reduceOnly 传参与净仓方向。下述冻结、分摊、补足时点是本系统规则。[Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/margining) · [SDK 8d8e554](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/exchange.py#L261-L295) · [Bybit](https://www.bybit.com/en/help-center/article/Order-Cost-USDT-Contract) · [pybit 6ca5c9a](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_v5_trade.py#L6-L27) · [OKX](https://www.okx.com/en-gb/help/iv-isolated-margin-mode) · [CLI 7abe885](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/cli/src/commands/swap.ts#L84-L111) · [Binance](https://www.binance.com/en/support/faq/detail/360033525271) · [SDK 4a34b44](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/api/trade_api.py#L1488-L1578)

每张按最差限价或市价保护价计算，卖出取下限，买入取上限。净张数绝对值 n，方向 d 为多 +1、空 −1，每张名义额 V。保守回款为 floor(保证金/n) + floor(−d × 成本/n) + d × V − ceil(V × taker 费率)。逐项向下并逐张计费，覆盖分笔成交舍入。用 i128 计算，负回款绝对值乘剩余量为缺口，超出金额范围拒绝。实际成交仍按实价、实际角色逐笔计费。

逐仓只减仓以对应仓位承担费用，不额外冻结钱包，缺口必须为零。全仓冻结至少覆盖缺口，原手续费预留最多取本单可动用的现金，回款足额时零可用也能减仓。挂单占用的可平量继续互斥。改价改量取新旧冻结较大者，按各自量价检查。双向检查同合约增仓单最差成交后能否继续覆盖平仓，逐仓抽保也要复核。触发的止盈止损按相同规则校验。确定未发的平仓单投递前再检查，结果未知时仍按原请求对账。

已成交回报必须落账。旧挂单或资金费扣款后若实收不足，逐仓部分平仓先将损失留在该腿剩余保证金中，结清时保护平仓前的钱包余额。全仓仅在池内仓位和委托均清空后补负现金。启用 risk 时，补足额沿用通知的 insurance，与成交、手续费、本片保险基金和未覆盖的 deficit 同次提交。预留基金不动用，后续入账优先补缺。无需新增持久化字段，升级时保留既有挂单、冻结和回报游标。已结历史不反向改账。

`filled` 是订单累计张数，`fills` 记录各笔合约序号、时点、maker 身份、价量、手续费和本笔已实现盈亏，供审计与历史查询。终态为成交完毕、撤单、拒单或明确未发。没有单独存储剩余量或部分成交布尔值。订单始终带下单或触发它的条件单的 `client_id`，系统单没有。`updated_ns` 取撮合回报时间，没有回报时取 Leader 时钟，对应 Hyperliquid `statusTimestamp`、Bybit `updatedTime`、OKX `uTime`、Binance `T`。`version` 每次用户可见变动递增，`last_log` 用于复核该账户对应的 Raft 位置。`GET /account/{user}` 是受信任的诊断接口，含内部订单依据和在途状态。对用户开放的快照只走私有网关。

## 结果日志与恢复

每组一个有界队列和单写任务。每次最多取 64 项，ReadIndex 后读取已应用的基准，在同一份稀疏变更上依序试算。资金、只减仓额度和委托号在批内立即占用。客户端只在校验完成后改动增量，可能发生多处写入的内部操作失败时回退该项变更。提议附带当前任期的 Leader 标识和基准 LogId，任一变化都使旧试算失效。每组最多一个批次在途，等多数派提交并应用才返回。各组可独立并行。

`Changes` 存受影响账户的最终值、请求摘要与回执、每份合约的最新回报和用价、终态、水位、系统复核记录以及批中逐步通知。`apply` 只替换这些值，更新投递索引并通知本地订阅者。Follower、Learner 和恢复过程均不重跑业务，不读取当前时间、撮合状态或价格。批中多次更改同一用户时，通知保留各自版本。

受理新单和改单、撤单、明确未发及撮合回报共用同一套订单收尾逻辑。按剩余风险更新冻结，再写活动单或终态并产生通知。待发改单与原单取较大的占用额。每片直接在试算增量里依次处理本片的成交方，最后才移动该合约游标。同片任一方失败时，整项回报输入连同手续费、回执、终态和通知一起回退，保留同一轮试算中此前成功的其他输入。这个回退边界只覆盖本片一次提交的回报块。跨块或跨片中断靠游标和重投收敛。

* `ContractAdmin.GetContract` 提供修订号、开闭时间和回报水位。配置限定每份合约价格上界。`Prices.Watch` 使用共享价格协议，按合约检查递增的 `(epoch, seq)`、非倒退时间、质量、有效期、正指数价与标记价及至少两个来源。空簿需要行情已同步且外部指数有效，柜台不自行填价。失联、过期和降级暂停依价委托与复核，撤单、补资和回报继续处理。成交按撮合价结算。普通跳价只更新内存，改账记录采用的完整报价、参数版本、上币依据与时点。
* `pending` 保存原始撮合命令和客户端键，改单携带候选参数。`retiring` 允许已发改单晚于撤单请求回报。先提交认领次数和发出时间，再由旁路调用 `OrderEntry.Submit`。按尝试号隔离旧回包。未入撮合队列的暂时失败可重试。断流或回包不明时保留占用，先等新的合约查询和回报水位追平，再以原始编号、时间和内容重投新单或撤单。重复拒绝和过期拒绝不能解冻原单。未知改单禁止盲重投，可撤原单，无法证明终态时保持待核对。明确未发的本地原因 −1、−2、−3 分别为冻结、主动撤回和下币。客户端键与投递尝试号相互独立。
* 每片一个 [`counter-settle`](settlement/main.rs)，绑定自己的单分区主题、消费组和 `shard`。同一合约的订单、成交和资金费指令共用连续序号。进程只查询本片游标，整条预检后每批最多提交 128 个事件。每片记录所有合约游标，只更新本片用户。写入 Raft 后才同步提交自己的下一位点。重放跳过已提交的序号，缺口停消费。临时不可用有限重试，失败由监督器重启。旧单主题配置省略 `shard` 时仍能分发普通回报，遇到资金费指令会停在原位点。
* `hot` 复用为[订单终态归档](#订单终态归档)的耐久投递队列，独立归档服务经 Kafka 消费，数据库连续落库水位经 Raft 确认后淘汰。
* 复用 OpenRaft、分段 raft-log、独立心跳通道和撮合快照采纳方式。各组持久化身份、投票、日志和提交水位。快照含成员、LogId、集群身份及完整状态，以 SHA-256 校验、临时文件同步、原子改名和目录同步发布。有 Learner 时由其遍历账本生成快照。已应用的成员变更若晚于现有快照，即使没有新交易也触发补拍。投票节点在已采纳位置领先于 Raft 公布位置时重试通知。投票副本在后台验证快照位置已应用、成员一致并且 LogId 命中本地 WAL，采纳后才允许清理旧日志。无 Learner 的部署在本地构建。Learner 全部离线时投票和交易继续，WAL 持续增长。节点启动先装载快照，再回放已提交的后缀，缺少必要快照时拒绝启动。
* 这是固定拓扑的受信任集群。变更分片数、成员、硬上限或持久化格式需要迁移。每个节点承载全组。快照采用内存整包传输，Raft HTTP 请求限制为 256 MiB。活跃账户整行替换，长期回执和审计记录尚无压缩策略，需监测内存、WAL、快照大小与历史库容量。调用方应限制订单规模及单批字节数，归档主题和客户端另有单条消息上限。

WAL 和 Raft 复制按位置编码 MessagePack。委托受理条件依次为版本、价格、上币规则、受理时间和可选费率。旧记录缺少末尾费率时使用原固定费率。只允许在尾部追加带默认值的字段。按名称编码的快照不能替代旧日志重放检查。使用过其他字段顺序的数据需单独迁移。

## 订单终态归档

柜台保留已结束但尚未确认归档的订单。可信调用方通过柜台 Leader 的 `GET /history/{user}` 分页读取，柜台合并热区与历史库。见[历史服务的写入、查询与恢复](../history/DESIGN.zh-CN.md)。

## 风控接入

`counter-margin` 负责无 I/O 计量。非投票副本先订阅 `Machine.updates`，再在同一读锁内读取账本与应用位置。忽略不大于该位置的消息，后续按连续日志位置重读所列账户。空日志也有位置，安装快照、广播丢失或缺口应重建镜像。`GET /mirror/{shard}` 暴露内部 Learner 镜像，含用户、回执、复核、价格、游标、任期和应用位置。

`POST /review/{shard}` 与镜像均要求 `x-control-token`，未配置时关闭。`key` 是分片内幂等键。`replica, term, applied` 用于确认已追平的成员与任期，`user_id, version, params` 限定账户和参数版本，`marks` 给出相关合约各自的价格版本。`scope` 为零时复核全仓，否则只复核指定合约。`round, step, freeze` 表示本轮锁定或释放。Leader 重新取价、计算权益、维持额、退出费、开仓占用和档位。冻结时禁止开新单和改单，撤销相关委托，已发送的交易等待事实回报。允许补资，释放必须在相关订单全部结束且复核安全后执行。

系统账户和内部请求号在用户范围以外。`system_user(shard,shards,0)` 为手续费账户。风控写入通过相同的 `Group::submit`、`Draft` 和结果回放，保护性 IOC 不允许用户撤改。扫描策略、强平轮次、接管、保险基金及 ADL 由风控实现，单独运行柜台只提供复核和冻结原语。

## 资金费与下币清算

2026-12-30 核对以下官方资料和四个 SDK 的默认分支。撮合指令、分片投递、ADL 回执与尾差分配是本系统的内部设计。只取线性永续净仓需要的语义。链接固定到核对过的客户端提交，用于确认字段和调用。时间窗口、收费方式以各自业务规则和具体公告为准。

* Hyperliquid [资金费](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding) · [下币](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/delisting) · [Python SDK](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/hyperliquid/info.py#L402-L451) 按小时结算，名义价值用预言机价。参考溢价与利率阻尼、按时间查询市场费率和用户资金流水的区分。验证者市场取下币前一小时现货预言机时间加权价。
* Bybit V5 linear [资金费](https://www.bybit.com/en/help-center/article/Funding-fee-calculation) · [下币](https://www.bybit.com/common-static/compliance/legal/BYBIT/d523ae8416d8b24d90ac66e1f1de5bd3.pdf#page=9) · [pybit](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_v5_market.py#L154) USDT 线性仓位按标记价计费，优先用可用余额。参考[费率历史](https://bybit-exchange.github.io/docs/v5/market/history-fund-rate)的 `fundingRate`、`fundingRateTimestamp` 和合约的 `fundingInterval`（分钟）。下币规则的常规窗口为此前 30 分钟指数均价，公告可覆盖。
* OKX V5 SWAP [资金费](https://www.okx.com/help/perps-funding-fee-mechanism) · [下币](https://www.okx.com/en-gb/help/okx-to-delist-perpetual-futures) · [Agent Trade Kit](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/core/src/tools/market.ts#L283-L337) 按标记名义计费，区分逐仓保证金与全仓权益。[历史接口](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-funding-rate-history)用 `realizedRate` 和 `fundingTime` 表达已结算结果。所引公告采用一小时指数均价，撤单、免额外费用、同刻免资金费。
* Binance USDⓈ-M [资金费](https://www.binance.com/en-AE/support/faq/detail/360033525031) · [下币](https://www.binance.com/en/support/announcement/detail/1d2b6970facd470dbba6a674e1595bd4) · [Python connector](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/models/get_funding_rate_history_response_inner.py) 参考 `fundingRate`、`fundingTime`、`markPrice` 与 `fundingIntervalHours`。所引公告先自动结算持仓再移除合约。公告没有给出通用下币均价窗口。

**周期依据**。2026-12-30 复核上述官方客户端版本。[Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals) 返回 `nextFundingTime`，按小时支付，八小时口径的费率按八分之一收付。[Bybit V5](https://bybit-exchange.github.io/docs/v5/market/instrument) 按币对给出分钟数 `fundingInterval`，[pybit](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_v5_market.py#L99-L173) 分别查询合约、行情和历史费率。Bybit 的费用说明（2026-05-12）允许调整频次。[OKX V5](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-funding-rate) 以 `fundingTime`、`nextFundingTime` 表示相邻结算点，机制说明（2026-10-28）列出 1、2、4、8 小时及动态调整。[Binance](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data#get-funding-rate-info) 与 [Python 模型](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/models/get_funding_rate_info_response_inner.py#L42-L43) 用 `fundingIntervalHours` 表示调整后的小时数，费用说明第 8 节讨论后续账期。各家费率归一化和自动调整规则不同。这里按合约使用整秒，手动改下一周期，沿用配置的每期利率和上限。生效点、版本校验和恢复规则由本系统定义。

**启用**。向所有柜台节点的配置合并下列对象。示例首期为 2027-01-01 00:00 UTC，部署时换成可取得完整前一周期行情、且晚于已有成交的未来 Unix 纳秒。只启用下币清算时将 `funding` 设为空对象。没有 `clearing` 时沿用旧部署行为。`brokers`、`topic`、`partitions` 指向价格服务原始历史。时间间隔、利率和费率上限都是每合约每期配置，不从交易所自动抓取。

```json
{
  "clearing": {
    "brokers": "127.0.0.1:9092",
    "topic": "perp-prices",
    "partitions": 1,
    "delist_window_secs": 3600,
    "funding": {
      "1": {
        "first_ns": 1798761600000000000,
        "interval_secs": 28800,
        "interest_ppm": 100,
        "cap_ppm": 750
      }
    }
  }
}
```

切换时暂停写入，等原投递水位、所有回报和在途结算追平，确认无未结账期并备份。升级所有撮合副本、价格发布者、事件解码端和柜台后，先建齐专属主题，统一配置撮合 `kafka.counter_topics` 和每片的消费进程，再启用资金费。在 `ListContract.rules.funding` 设置与上述柜台配置相同的周期参数。旧计划迁移时，撮合首期用柜台下一未结算的未来时点。不要在未决旧账期中间切换。旧版已传给下一片的余数不会再次入账。保留原账本身份和价格历史，`clearing.meta` 固定柜台策略，修改静态配置或降级需要迁移。旧快照缺少下币时点和撤单终点时须从原始日志恢复。

**在线改周期**。首次使用前先升级全部撮合副本、事件编解码端、柜台和扫描副本。旧数据缺失可选字段时沿用原计划。已写入新类型日志或已启用新间隔后，旧版本不能直接回滚。此后通过撮合 [ContractAdmin](../admin/DESIGN.zh-CN.md#在线调整资金费周期) 改期，无需重启。保留柜台初始配置及 `clearing.meta`，预留能覆盖新间隔的历史。

本片以初始首期或上次已结 T 加当前间隔校验下一条指令。每条 `Funding.interval_secs` 描述刚结束的窗口，`next_interval_secs` 只在切换时出现。先按旧间隔定价，缺历史或等待 ADL 回执时连同指令留在原期。完成本期收付时在同一条日志内更新 `clearing[contract_id].interval_secs`，缺省使用初始间隔。之后从刚结算的 T 起按新间隔计算到期时间和采样窗口。落后分片逐条重放同一事件流，不能用撮合当前查询结果覆盖过去的窗口。改期不重置余数。

**价格和金额**。柜台读取 `[T-窗口,T)` 的固定频率样本，按 `epoch,seq` 去重，核对前驱、换届和时间顺序。先核对窗前记录或前驱为零的首发记录，读到同合约首条时间达到 T 的样本才封口。至少两个有效源、正指数，资金费还要求 Live、正标记和溢价。窗口首尾及有效样本间隔须小于 TTL。跳号、冲突、历史不足或价格越界暂停处理。保留期覆盖最长窗口、故障与重放时间，下币后继续发布到时间越过 T。先恢复可核对的原始历史，再重试未确认回报。不要用现价补历史。

* 资金费每 `interval_secs` 秒结一次，首期 `first_ns`。`P` 为有效 `premium_ppm` 算术平均，向零取整。`R = clamp(P + clamp(interest_ppm - P, -500, 500), -cap_ppm, cap_ppm)`，单位为每期百万分之一。用 T 前最后有效标记价计名义。正费率多付空收。按当前每张 0.001 BTC 的规格，微 USDT 变动为 `-带符号张数 × 价格 × R / 1000`。每片按用户号升序，以 i128 计算本片累计净张数对应的收付分子，加上本片该合约的期初余数，舍入到最近微 USDT，恰好一半向零取整。本次与上次累计舍入值的差额记入当前账户。超范围拒绝。全仓变动可用现金，逐仓变动该仓保证金，系统仓变动本片保险基金。新账户版本触发风控复算。
* 下币取前 `delist_window_secs` 秒有效指数的算术均值，按报价单位四舍五入。同刻跳过资金费，早先到期的逐期补结。不产生撮合成交、手续费或公开行情。撤单回报先释放冻结，未入簿委托按未发送结束。按旧成本结清剩余仓位，释放保证金，清理相关止盈止损、风险锁和 ADL 指示。保留其他合约。系统仓损益归保险基金。启用风控时，逐仓穿仓或最后一笔全仓敞口关闭后的负现金由本片基金补足。只动用可用额度，未覆盖部分记 `results.deficit`，后续基金入账优先冲抵，合并核账时扣除缺口。

每个分片以千分之一微 USDT 记独立尾差。用 `funding.lots` 表示本期含系统仓的净张数，`funding.amount` 为本片入账总额（微 USDT）。对同一指令可按下式核对各片收付。

```text
1000 × amount + remainder − opening_remainder = −lots × price × rate_ppm
```

`remainder` 范围为 −500 至 500，随账本提交，同片同合约下一期接续。下币保留最终余数。跨片核账以同一 T、序号、价格版本和费率为准，净张数和应为零，入账金额加余数变动之和应为零。分拆仓位可能导致单期整数收付相差一个或多个微 USDT。差额完整保留在余数里，不动用保险基金，不向其他片派发补差任务。保留每片 `funding settled` 结果日志用于跨期核对，按分片、合约和 T 去重。

**一致性**。只有撮合发出的 `Funding` 能创建资金费 `pending`。使用指令自身的合约序号和时间 T 校验期次、周期、利率和上限。前序成交先入账，指令与待结状态一起持久化，同批后续事件亦须等本片完成。到期、指令缺失或价格历史不足时暂停该合约新增风险。各片独立读取同一原始历史，按相同规则定价，不读取其他柜台的状态。下币按本片消费到 `delisted_seq` 的进度触发。账户、通知、余数和完成进度在本片同一条 Raft 日志提交，单片变更仍须满足 256 MiB 限制。

跨片 ADL 的源片在同合约仍有 `InFlight` 时等待自己的回执。目标片先查去重表，已减仓的任务返回原实减量。首次到达时若账期不一致、已到结算点或已下币，提交实减为零的终态。源片据实冲销后按剩余系统仓计费。目标片可先结算，重复投递、选举和重启均沿用已提交结果。详见[任务与恢复](../adl/DESIGN.zh-CN.md#任务与恢复)。

`GET /status/{shard}?consistent=true` 返回 `clearing[contract_id]`。`pending` 表示等待的边界，`last` 为最近一期的时间、撮合序号、是否下币、结算价、可选实收费率和最后采样版本。`remainder` 是千分之一微 USDT 单位的有符号余数。私有账户 `funding` 为累计净收付。`funding` 通知带 `time_ns, price, rate_ppm, funding_delta`。`delist` 通知对实际清仓给出 `time_ns, side, qty, price, pnl` 和可选的 `insurance` 补足额。两类通知都沿用账户版本和推送序列，不分配虚构订单号。

## 部署

在仓库根目录执行 `cargo build --release --locked -p counter-server -p private-gateway --bins`。配置示例见 [英文启动说明](DESIGN.md#deployment)。各节点使用各自的 `node` 和 `dir`，其余拓扑相同。首次仅一个投票节点传 `--bootstrap`，恢复时均不传。`GET /status/{shard}?consistent=true` 用于定位可写 Leader，省略参数可查看本地应用和归档水位。内网客户端应只在确认可写的分片上发起请求。

# USDT 线性永续风险决策

[English](DESIGN.md) · [柜台与订单](../DESIGN.zh-CN.md) · [定点计量](../margin/DESIGN.zh-CN.md) · [价格](../../market/price/protocol/DESIGN.zh-CN.md) · [ADL 与投递](../../adl/DESIGN.zh-CN.md)

## 业务依据与取舍

范围为单向净仓的 USDT 线性永续。核对了四家的公开文档、本地整理的接口说明和下述官方客户端版本。SDK 用于核实参数、符号及可空值。各交易所的内部账本、分片、选主、基金预留和重试细节无法从公开协议证实。下文算法、参数和可靠性机制均为本系统选择。

| 依据 | 对应语义与差异 |
|---|---|
| Hyperliquid [保证金](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/margining) · [分档](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/margin-tiers) · [清算](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/liquidations) · [Rust SDK](https://github.com/hyperliquid-dex/hyperliquid-rust-sdk/blob/fafdbc2e3e5cc0bf1bda31dc49e2b0317bf6233c/src/info/sub_structs.rs) | 从有符号仓位、入场价及保证金模式提取净张数、总成本、已交保证金。沿用连续扣减的档位模型。其抵押品、部分平仓比例和后备流动性池规则不移植。|
| Bybit UTA [强平流程](https://www.bybit.com/en/help-center/article/UTA-Trading-Rules-Liquidation-Process) · [仓位](https://bybit-exchange.github.io/docs/v5/position) · [订单](https://bybit-exchange.github.io/docs/v5/websocket/private/order) · [成交](https://bybit-exchange.github.io/docs/v5/websocket/private/execution) · [pybit](https://github.com/bybit-exchange/pybit/blob/23c783fd34fc3119a2f95d00e02669a6fccea630/pybit/unified_trading.py) | 将方向和 size 合并为 lots。逐仓用该腿保证金，全仓按池重估。保留按下一低档差量发 IOC 的能力。订单与执行回报分开处理，撤单响应不能确定实际成交量。|
| OKX V5 [SWAP](https://www.okx.com/docs-v5/en/) · [强平条件](https://www.okx.com/en-gb/help/how-to-calculate-the-price-what-are-the-conditions-for-strong-flat) · [官方 CLI](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/cli/src/commands/swap.ts) | 参考净仓 pos、mgnMode、markPx、估计 liqPx，保留撤单后重算。全仓存在多个价格变量，不存单一强平价。|
| Binance USDⓈ-M [风险处置](https://www.binance.com/en/support/faq/detail/360033525271) · [交易接口](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade) · [官方 connector](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/rest_api/models/position_information_v3_response_inner.py) | positionAmt 对应带符号净仓。保留限价保护、破产价接管和基金损益，账户决策放在柜台。|

同一用户只保留一个 client_id 命名空间，复用柜台的订单、撤改、成交序号与幂等校验。强平使用现有限价 IOC。reduce_only 预占已有仓位，禁止反向开仓。条件单仅支持按标记价触发的限价止盈或止损。[柜台](../DESIGN.zh-CN.md#资金费与下币清算)将资金费计入逐仓保证金或全仓现金。扫描器按新账户版本重新求解。与周期资金费的区别见[资金费规则](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding)。

## 计量与筛选

合约 ID 为正 u32。价格是 i64 整数 USDT，tick 为委托价步长。一张为 0.001 标的，qty、step、liquidity 使用 u64 张，lots 使用 i64，正多负空。金额和总成本为 i64 微 USDT。用户、订单、轮次、应用位置、版本和 Unix 纳秒使用 u64。费率为 u32 基点。用户分片为 u16。价格与张数各以 1,000,000 为上限，名义金额 N = 价格 × 绝对张数 × 1000。比率和分摊使用 i128，向下分摊历史成本，末笔取尽余数。金额加法和窄化溢出拒绝写入。柜台保存订单获准时的费率，重放应用已提交的结果。

柜台按[用户选择的杠杆](../DESIGN.zh-CN.md#杠杆)计算初始保证金和增仓冻结。扫描副本使用变更后的实账余额，按同一 counter-margin 规则表计算维持额。取首个 cap ≥ N 的档，维持保证金为 ceil(N × bps / 10000) − deduction。扣减额在相邻上限保证连续。fixed_mm 只在合约明确采用固定维持额时提供，非空仓每腿固定收取且没有降档。费率按笔向上到微 USDT，普通订单按单张最坏成交价冻结，覆盖碎片成交的舍入。无额外强平罚金。

逐仓范围为合约 ID。全仓范围为 0，包含所有未指定逐仓的腿。逐仓权益为已交保证金加浮盈亏。全仓另加可用余额及属于全仓的在单冻结额。每腿浮盈亏为 sign(lots) × (N − cost)。需求 R 包括维持保证金和按标记价估算的 taker 平仓费。全仓还计入全仓增仓挂单冻结。逐仓委托从钱包冻结，不能再从该腿权益扣一次。权益 ≤ ceil(4R/3) 预警，≤ R 触线。解冻只要求严格大于 R 或空仓。未触线且退出预警区清除预警。

每个非投票柜台进程对各用户组热算。按快照及已应用结果更新变更用户，应用位置断层、广播丢失或安装快照时重建。逐仓按方向二分求最后危险整数价格，有序索引同时覆盖预警回退。全仓以合约倒排。用距触线和预警边界较小的绝对余量 S 为安全垫。对 n 条腿中的每腿设置双向边界，距离为 max(1, floor(S/(4 × n × |lots| × 1000))) 向下取二次幂。斜率上限包含 1 倍盈亏、至多 0.5 倍维持及 0.1 倍费用，再计入预警倍数和微单位进位仍低于 4。任一腿跨桶便复核整个池，未跨桶时锚点不随小跳漂移。待价的腿单独建索引。正常跳价只访问跨界范围。

Leader 校验成员身份、复制进度和 ReadIndex。追平的副本获得写入结果日志的 replica、term、generation。心跳续约限本任期，过期后换代。备用副本继续热算。扫描和柜台分别消费 Prices.Watch，要求 Live、至少两个有效源、正指数与标记价、时间和版本有效。断流、过期、降级或缺任一相关合约时暂停新决策。提案包含用户版本、参数版本、轮次与步骤、每腿价格版本、风险明细与动作。提交前在本地重算，同任期同价才接受更高序号，结果记录实际采用的价格。旧副本、补保、自平、回弹或同批次早先改账导致的不匹配均拒绝。普通价格变化不写 Raft。已发出的终态回报继续处理。

## 柜台执行与基金

内部 POST /write 延续柜台身份键。Mode 使用 contract_id 与 isolated，仅允许空仓无单时切换。Margin 用带符号的微 USDT delta 在钱包和逐仓间划转，抽走保证金必须让来源仍安全。Stop 提供 contract_id、above、trigger、limit、qty，达到含等号的阈值时复核可平量。CancelStop.key 引用原 client_id。

1. 每个范围至多一个 Round。写入锁、清掉范围内待触发单，撤销能确认未投递的委托并排队撤其余订单。未知投递先走柜台原有对账。允许补保、撤单和在途结算，禁止增加风险。等到全部普通单、撤改单和本轮 IOC 的终态入账才重新求解。
2. 优先选 liquidity 较高的可降档腿，同值按合约号。上限按标记价换算，余仓向下取整到 step，单次减量受 liquidity 限制。它是配置的切片上限，真实可成交量由订单簿决定。破产保护价按卖出除以 1 减费率后向上取 tick，买入除以 1 加费率后向下取 tick。成交改善归用户，逐仓剩余保证金保留实结盈亏并扣费。零成交标记该轮该腿已尝试，部分成交按实际重新求解。
3. 权益非正或没有可降档腿时同一提交逐腿转交同片系统子账户。以池总名义 T 和权益 E 按名义比例分摊，多空破产价为 mark × (T − sign(lots) × E) / T。多仓向上，空仓向下取 tick，尾差留用户。逐仓退化为按成本和保证金求解。超出正报价域时约束到价格边界，仍不能保护账户则整笔拒绝并保留冻结。转移前后净仓不变，系统以破产价建成本，无虚构撮合成交。
4. 每片独立资本额度，子账户 0 收手续费，1 为保险基金，其余按接管批次隔离。首次激活将配置的本片初始资本入账一次。基金可用额与冻结额沿用柜台账户，合并余额为各片两项之和扣除各片 `results.deficit`。逐笔损益在同片直接归集，不跨片借用额度。每批 Ready 在盘口下单前预留整笔最坏逆差与逐张 taker 费。Book 期间只有一个受保护 IOC，逐笔按实际释放预留并把盈亏扣费后转入基金，终态释放未成交余量。价带从 band_bps 起最多倍增到 10000，试完最宽档等待标记变化。低于预留需求或触及 red_line 转 Adl。未确认的盘口余量不会进入 ADL。详见 [ADL](../../adl/DESIGN.zh-CN.md)。

[Bybit 触发平仓](https://www.bybit.com/en/help-center/article/Close-On-Trigger-Order)供语义参考。本系统先保留已有只减仓占用。受理条件时没有可减量就拒绝，条件本身不占量。主柜台按合约索引检查 Prices.Watch 实际观察到的有效标记样本，触发方向包含等号。命中后携样本排入本片写队列。提交时要求同一行情任期、样本未过期且当前报价有效。后续同任期回穿不撤销已观察的命中。使用最新值订阅，断流、切主、队列饱和或订阅合并期间无法保证捕获每个瞬时越线。

同一样本按用户和原条件键升序排队。以柜台提交顺序裁定撤单和触发。每个条件最多生成一笔只减仓限价 IOC，数量取申请量和剩余可减量的较小者。已归零、风险冻结、主动撤销、无余量或保护不足均在原键留下结果。子单成交与否另查委托终态。详见[私推](../../push/private/DESIGN.zh-CN.md)。

私推沿用用户版本。margin_warning、margin_safe、freeze、release、liquidation_ioc 表达风险变化。全仓范围省略合约号。takeover 与 adl_close 携带合约、减仓方向、实际 qty、price、pnl 和新仓位，无订单号和撮合 fill。每腿各有通知，同一提交可包含多个连续版本。断线按网关账户快照重建 risk 中的逐仓集合、条件单、预警和灯级。内部状态与提案端点仅供受信服务访问。启用 risk 会更改集群指纹，必须一致部署。旧集群不得直接换配置重用数据目录。

用户与系统的委托共用柜台的发单、撤单和终态结算。强平只在终态解除该轮委托占用，系统订单按实际成交结转基金，剩余预留在终态释放。扫描和复核共用价格校验，按决策涉及的保证金池逐腿检查，其他合约断流不阻塞无关的逐仓。

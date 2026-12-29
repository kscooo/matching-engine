# ADL 排名、任务与结算

[English](DESIGN.md) · [强平与保险](../risk-engine/DESIGN.zh-CN.md) · [柜台](../counter-server/DESIGN.zh-CN.md) · [可运行配置模板](DESIGN.md#deployment)

## 业务选择

核对 SDK 的固定版本见[四家映射](../risk-engine/DESIGN.zh-CN.md#业务依据与取舍)。以下资料界定可观察的业务语义。公式中的分母、取整、并列顺序、预扣时间、分片和可靠投递均为本项目的决定。

- [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/auto-deleveraging) 披露的指标使用标记价与入场价比值及名义价值与账户价值的比值，成交参照上一标记价。这里按带方向的浮盈率衡量盈利，沿用接管成本结算。
- [Bybit](https://www.bybit.com/en/help-center/article/Auto-Deleveraging-ADL) 按杠杆收益排序，在其保险规则下使用破产价。[V5 枚举](https://bybit-exchange.github.io/docs/v5/enum#adlrankindicator) 的五级提示适用于用户展示。这里限定两种估值下均盈利，未覆盖时保留系统仓位。
- [OKX](https://www.okx.com/help/iv-introduction-to-auto-deleveraging-adl) 按方向定义盈亏率，展示还考虑累计仓位规模，基金接近耗尽时可能按破产价处理。这里等权按人数分档，灯级不参与选人。
- [Binance USDⓈ-M](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#position-adl-quantile-estimation) 的分位数取 0 到 4。这里使用 1 到 5 表示从低到高，0 只表达清除。各家的触发线不直接用作系统参数。

## 排名与指示

服务按合约部署。各用户分片的活跃扫描副本从同一合约倒排集合计算同向排名。排除系统账户、锁定范围、无可减量、标记价不全、非正权益及非盈利。真实选人还要求在接管破产价下有利润。可减量为绝对张数减已占用的 reduce_only 量，改量途中取新旧较大值。正权益为所属保证金池当前权益。

取浮盈 U、成本 C、标记名义 N 和权益 E。评分为 floor(floor(U × 10⁹ / C) × N / E)，即收益率乘有效杠杆。i128 中间值，饱和到 u64。评分降序，然后按分片号及用户号升序。每个方向低频发送用户号与分数摘要。只有每片摘要都有效才生成等级。第 i 名从 0 起，人数 n，灯级 5 − floor(5i/n)。用户版本推进时推 adl_level，私有快照仅保存非零级别。丢失缓存可重建。

触发时 POST /select 向每个用户分片的 /risk/top 并发取 K 名。按相同键归并，只有分页尾部仍可能超过当前最优时才补拉。换扫描副本、任期或应用进度变化、同页价格基准变更均重试。不完整或候选耗尽时暂停派发。两秒预扣按 task_id 归属，同一请求不重复占量，其他任务按候选版本扣除。预扣仅减少碰撞，过期或服务重启不能解锁柜台额度。

分片只排序本页需要的候选前缀。用同一排序键做分区和页内排序，保证跨页并列顺序稳定。灯级摘要由服务统一排序，扫描副本无需再排序。

## 任务与恢复

1. 系统账户所在 Leader 从 Adl 阶段选择候选，复核合约、方向、标记版本、系统余量与盘口终态。写入 InFlight 的 task_id 由源分片、批次和本批次任务序号组成。保留源与目标分片、系统与用户号、候选版本、合约、带系统方向的锁定张数、接管价及参数版本。对手方向取反。每批同一时刻只有一笔在途，余量等待该笔明确终态。
2. 提交后旁路把原任务送 Kafka。独立 counter-adl-relay 按目标分片读取，调用其 /risk/task。对手方 Leader 在当前账本重新检查方向、锁、已占用量和破产价盈利。候选版本变化允许实际减量变小。按实际减量分摊成本并释放保证金。内部对冲无撮合费。写入完整任务、actual、pnl 及目标 log_index，实减 0 也提交。相同 task_id 和载荷返回原终态，不同载荷拒绝。
3. 回执以同一键送入源分片的 Kafka 分区，调用 /risk/ack。源 Leader 核对原任务及实减上限，按实际量原成本冲销并记录确认。只有此时剩余敞口才能继续选人。排除已处理的候选版本。未知回执只会重发相同任务。两侧终态和进行中任务均进入快照。队列偏移只能在下一跳确认后提交。中间时刻按目标已结算但源尚未确认的 actual 解释临时多空差。
4. 合约价格失效期间停选新任务，已锁的任务可按固定价继续结算。队列不可用时保留系统仓和在途额度。检查只读的 /risk/state/{shard}、柜台 /status/{shard}、队列滞后和未覆盖的批次。分片恢复、扫描追平、价格恢复后自动继续。不允许人工删除回执或改派。重启时复用原目录、指纹和专属主题。终态去重记录当前没有自动过期。

部署时按[英文模板](DESIGN.md#deployment)在每个节点添加一致的 risk 对象，按合约配置 adl 地址。只在首次初始化时使用一次 --bootstrap。使用独立、有写入控制的 Kafka 主题，每个用户分片一个分区。为扫描、选人及中继设置相同内部令牌并限制路由访问。私有网关只转发用户自己的账户状态。服务监听端口置于受信任的内部网络并在传输层保护。

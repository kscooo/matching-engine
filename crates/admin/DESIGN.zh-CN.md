# 合约上币与下币

[English](DESIGN.md) · [系统设计](../../DESIGN.zh-CN.md) · [撮合实现](../matching/raft/src/contract_admin.rs)

`admin/` 记录合约管理流程。当前由外部管理端发起，仓库中没有独立的管理台进程。

管理端负责让撮合、柜台和行情使用一致的合约编号和交易时间。[ContractAdmin](../matching/protocol/proto/contract_admin.proto) 回包只确认本组提交和执行。首次 `ListContract` 用版本 0，相同计划可重试。改期须带 `GetContract` 的 `revision`，可以改交易时间或一次性启用资金费计划，开盘后锁定开盘时间，到期后不能延期。

交易区间为 `[open_at_ns, close_at_ns)`，默认立即开盘且不下币。待开盘可订阅空盘口。Leader 入队、组批都校验时间，副本按日志复核，越界返回 `ContractNotOpen`。Leader 每 100 毫秒检查到期计划并写下币日志，切主或重启后补做，过期计划已修改则跳过。

`ContractRules.funding` 由上币服务随合约计划写入 Raft。已上市合约用当前版本一次性启用，首期必须在未来且不早于开盘。启用后禁止用 `ListContract` 替换或删除资金费计划。字段含义和四家官方资料见[柜台设计](../counter/DESIGN.zh-CN.md#资金费与下币清算)。撮合复制时间和计费参数，柜台计算实际费率和收付。

每个合约用已应用的单调时间 `GetContract.timestamp_ns` 推算下个账期。应用订单批次前，依次为所有到期的 T 发出 `Funding`。该指令占用一个合约 `seq`，时间戳为 T，排在同刻成交前，携带周期秒数、每期利率和费率上限供柜台复核。它不会生成订单、成交或深度更新。静默时 Leader 每 100 毫秒检查计划并在到期时提交空批次。切主、快照恢复或重复空批次沿用同一账簿时间。保留原 `FenceContract` 接口，新柜台无需调用。若下币先于或等于 T，撮合只补发停止前的期次。

## 在线调整风险档位

启用风控的合约通过撮合 `admin_addr` 上的 `exchange.v1.ContractAdmin` 修改。首次使用前统一升级所有撮合副本、协议消费者、柜台和扫描副本，确认每片均配置该合约的风控和回报流。保留启动配置和 `leverage.meta` 作为恢复基线。写入新日志后不支持直接降级。

1. 用 `GetContract` 读取合约当前 `revision`。缺少 `risk_tiers` 表示尚未覆盖柜台启动表，风险版本为 0。管理员可从柜台的合约账户查询读取当前表。调用 `SetRiskTiers` 整表替换，不能只提交有变化的档位。以下使用 Protobuf JSON，金额为微 USDT。

```json
{
  "contractId": 1,
  "expectedRevision": "42",
  "tiers": [
    {"cap": "300000000000", "bps": 500, "maxLeverage": 10},
    {"cap": "1000000000000000", "bps": 1000, "maxLeverage": 5}
  ]
}
```

2. 提交 1 至 128 档。每档的 `cap` 是正的含上界名义价值，严格递增，末档至少覆盖最大价乘最大张数折合的 10¹⁵ 微 USDT。`max_leverage` 是非递增的正整数倍数。`bps` 是非递减的维持保证金率，范围 1 至 5000 基点。首档扣除额为 0，其后逐档累加上一档上界乘两档费率差再除以 10000。使用有符号 128 位中间值，不能精确到微 USDT 则拒绝。撮合和柜台共用校验。示例第二档扣除 15000 USDT。
3. 改档、改交易时间和改资金费计划共用管理版本。版本为 0 或表非法返回 `INVALID_ARGUMENT`，未知合约返回 `NOT_FOUND`，版本冲突或已经截止返回 `FAILED_PRECONDITION`。当前表与请求相同的重试允许旧的非零版本，不额外发事件。超时先读回核对。恢复旧表也要用当前版本提交一次新变更。
4. 撮合按日志时间先发到期资金费，再发一条带全表的 `RiskTiers`，占用合约的一个事件序号。两项版本均更新为本次日志索引。以后改交易时间或资金费周期只更新管理版本。相同内容重试的 `log_index` 可不同，以读回的 `risk_tiers.revision` 为准。各柜台独立消费，[复核存量仓位和挂单](../counter/DESIGN.zh-CN.md#在线换档)。回包确认撮合提交。逐片核对账户查询的 `risk.revision` 和回报进度，撤单完成以撤单或成交终态为准。

## 在线调整资金费周期

在撮合 `admin_addr` 上调用 `exchange.v1.ContractAdmin`，按合约管理。先用 `GetContract` 读取当前 `rules.funding`、`revision` 和 `next_funding_ns`。最后一项是按订单簿时间推算的最近未发指令时点 T（Unix 纳秒），未启用或下币前无下一期时省略。柜台入账进度另查各片状态。

1. 在 T 前调用 `SetFundingInterval`，传 `contract_id`、`expected_revision = revision`、`after_ns = T` 和 `interval_secs`（1 至 86400 整秒）。Leader 将接收时间和请求放入同一条 Raft 日志。应用时复核版本、目标时点、时间范围和下次时间溢出。T 已到、已错过或变更冲突返回 `FAILED_PRECONDITION`。先读回核对，不能自动将过期请求转给下期。
2. 每合约只保存一项 `pending_interval_secs`，绑定最近未发指令的 T。相同目标在 T 前重试不改版本。用最新版本可覆盖，填回当前周期可取消。有效变更将 `revision` 置为本次日志索引。回包 `log_index` 表示本次写入位置，重试后以查询到的版本为准。管理操作不推进订单簿时间和事件序号。若下币使 T 失效，丢弃待生效值。
3. 原账期在 T 按旧间隔结算一次。仅切换时在同一条 `Funding` 中附带 `next_interval_secs`。以 T 为起点，更新 `rules.funding.interval_secs`，将 `first_ns` 设为新阶段第一次结算时间 T 加新间隔，清空待生效值。每期利率和上限不变。管理版本沿用已提交的值。快照记录当前阶段和待生效值，补发每期都重新计算下一个时点。比如原定 08:00 结算，提前把 8 小时改为 4 小时，则 08:00 结完原期，12:00 结下一期。

## 下币

到期先显示 `CLOSING`，撤完单改为 `DELISTED`。紧急 `DelistContract` 可直接终止待开盘或交易中的合约。每笔挂单发一条 `ContractDelisted` 撤单回报，首次下币将终止时间 `delisted_at_ns` 和撤单结束时的 `delisted_seq` 写入状态，并由 `GetContract` 返回。前者取定时截止和实际停止的较早值。后续拒单只推进 `last_seq`。消费到撤单结束序号才能确认清空并执行[柜台存量仓位清算](../counter/DESIGN.zh-CN.md#资金费与下币清算)。同组需等待撤单。重新上线或修改不支持在线变更的交易规则须用新编号。

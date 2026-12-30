# 合约上币与下币

[English](DESIGN.md) · [系统设计](../../DESIGN.zh-CN.md) · [撮合实现](../matching/raft/src/contract_admin.rs)

`admin/` 记录合约管理流程。当前由外部管理端发起，仓库中没有独立的管理台进程。

管理端负责让撮合、柜台和行情使用一致的合约编号和交易时间。[ContractAdmin](../matching/protocol/proto/contract_admin.proto) 回包只确认本组提交和执行。首次 `ListContract` 用版本 0，相同计划可重试。改期须带 `GetContract` 的 `revision`，只能改时间，开盘后锁定开盘时间，到期后不能延期。

交易区间为 `[open_at_ns, close_at_ns)`，默认立即开盘且不下币。待开盘可订阅空盘口。Leader 入队、组批都校验时间，副本按日志复核，越界返回 `ContractNotOpen`。Leader 每 100 毫秒检查到期计划并写下币日志，切主或重启后补做，过期计划已修改则跳过。

`GetContract.timestamp_ns` 是订单簿已经应用的单调时间。柜台在资金费到期而市场静默时调用 `FenceContract`，由撮合 Leader 取时并提交空批次。该批次只推进时间，不修改交易计划或产生订单、成交、深度事件。后续批次的事件时间至少为此值。重复请求不推进回报序号。

到期先显示 `CLOSING`，撤完单改为 `DELISTED`。紧急 `DelistContract` 可直接终止待开盘或交易中的合约。每笔挂单发一条 `ContractDelisted` 撤单回报，首次下币将终止时间 `delisted_at_ns` 和撤单结束时的 `delisted_seq` 写入状态，并由 `GetContract` 返回。前者取定时截止和实际停止的较早值。后续拒单只推进 `last_seq`。消费到撤单结束序号才能确认清空并执行[柜台存量仓位清算](../counter/DESIGN.zh-CN.md#资金费与下币清算)。同组需等待撤单。重新上线或换规则必须用新编号。

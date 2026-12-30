# 内部价格流

[English](DESIGN.md) · [协议](proto/prices.proto) · [价格计算](../price-service/DESIGN.zh-CN.md)

cex.prices.v1 按 contract_id 订阅，整数报价沿用合约价格单位。LocalMarket.Watch 从已同步盘口给出可缺失的 bid 和 ask，update_seq 属于深度，timestamp_ns 是快照或最近增量的 Unix 纳秒时间。last 和 last_trade_ns 是可用的最近成交与其独立事件时间。无成交时都缺失。静默探测成功可以重复原始值。同步空簿 ready=true，断流或失去有效性后 ready=false。开盘前可预热，是否接受订单仍以交易计划为准。

Prices.Watch 直连发布者，重连先取当前值。epoch 是该合约的锁创建修订，seq 从 1 开始。timestamp_ns 为采样时间。index_price 供展示，mark_price 用于风控。valid_sources 为过滤后计数，status 为 Live 或 Degraded。缺值与 0 分开，未定义状态不可用于决策。只保留最新样本，可合并中间版本。

柜台和扫描副本各自调用 `price_api::follow(&endpoints, contract_id, ttl)` 并保留接收器。读取时调用 `receiver.borrow().as_ref().and_then(|p| p.risk_mark(price_api::now_ns(), ttl))`。同合约版本按 (epoch, seq) 严格递增，不接受时间倒退、未来或年龄达到 ttl 的样本。流中断清空有效值，保留版本上界。100 ms 后重连。选择高于采样周期且满足风险预算的 ttl。有效标记须为 Live、至少两个有效源、指数和标记都为正且未过期。暂停新决策直到下一条有效样本，复核时重新读取价格和版本。风控只读实时价格。柜台另从 Kafka 连续历史读取指数、标记和可选的 `premium_ppm` 用于[结算](../counter-server/DESIGN.zh-CN.md#资金费与下币清算)。溢价为有符号百万分数，旧数据缺值不能解释为零。

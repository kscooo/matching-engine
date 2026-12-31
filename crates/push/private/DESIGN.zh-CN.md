# 私有推送与断线对账

[English](DESIGN.md) · [柜台协议与四家交易所的字段映射](../../counter/DESIGN.zh-CN.md)

启用 `risk` 后采用[逐仓与全仓风险规则](../../counter/risk/DESIGN.zh-CN.md)及[跨片 ADL](../../adl/DESIGN.zh-CN.md)。账户快照增加 `risk`，锁仅展示范围。内部转移在私推中提供实结价量和盈亏。以下为基础模式。

独立进程通过 `Authorization: Bearer <session>` 确定用户。`sessions` 是入口签发的不透明会话到用户号的本地映射。部署时使用独立随机密钥，保护配置，轮换时重启网关。外部连接在受信任的 TLS 入口终止，柜台只在内部网络可见。查询参数、消息内容及路径均不能选取其他用户。

1. 客户端先连接 `/private`。网关按用户路由，每个用户首个连接才使用 `upstream_token` 订阅相应分片 Leader 的 `/feed/{shard}/{user}`。Leader 在同一把锁内建立订阅并读取用户版本。网关的后续连接复用上游，最后一条连接释放时关闭上游。柜台没有为离线用户维护推送队列。
2. 首帧 `ready=true` 带 `user_id, shard, log_index, version`。前两项说明身份和来源，后两项是日志位置及用户单调版本。同批可有多个版本，同一个日志位置不能代替用户去重键。客户端缓冲期间的增量，同时用相同凭据请求 `GET /account`。丢弃不高于快照版本的增量，再按连续版本应用后续消息。`client_id` 可选，指定时返回该请求的回执。快照只包含可用、冻结、累计手续费、已实现盈亏、锁、净仓和活动单。订单以订单号为键。
3. `change` 携带新余额、累计费、关联订单和仓位。`qty` 为订单总量，`filled` 为累计量。`fill` 只含本人本笔价量、角色、时点、合约序号、费用和已实现盈亏。其他撮合回报用 `event_seq`。`event` 区分受理动作、挂单确认、改单及冻结变化。`end` 是订单终态，成交与终态可同帧出现。冻结时先逐笔推送未发即结束的订单。订单带 `client_id` 和 `updated_ns`。价格、金额、张数、时间和大整数沿用柜台协议，使用无损 JSON 整数解析。可信调用方可通过[柜台历史查询](../../history/DESIGN.zh-CN.md#分页查询)读取终态订单及其成交。
4. 网关核对上游身份、分片、连续版本和心跳。源头和网关各用 256 条有界广播缓存。慢连接、版本跳跃、失去上游或多数派时断开，重新连接后按上一步骤对账。私推不保证逐条重放。阻塞网络发送不进入账本提交路径。

启用风控后，`GET /account?contract_id=1` 在 `risk.leverage["1"]` 返回实际生效倍数，在 `risk.tiers["1"]` 返回按上界递增排列的档位和最大倍数。未知合约返回 422。省略合约号时只返回已保存的倍数，含换档时为存量仓位和挂单保留的原倍数。指定合约时，`risk.revision["1"]` 表示本片已应用的档位版本，0 表示启动配置。每档返回含上界名义价值 `cap`、维持率 `bps`、`max_leverage` 和连续扣除额 `deduction`，金额为微 USDT。固定维持额生效时另有 `risk.fixed_mm`。受影响用户收到 `risk_tiers` 事件后按 `contract_id` 取快照，核对版本至少达到 `risk_revision`。事件中的 `leverage` 是保留的实际倍数，可能高于新上限。`leverage` 事件携带合约号、所选倍数、更新后的余额及已有仓位。需要逐单冻结额时按版本重新取快照。收到 `delist` 时清除该合约的杠杆设置。

条件单沿用用户原始 `client_id`。受理和主动撤销发 `condition_placed` 和 `condition_canceled`。触发时 `time_ns` 为命中标记样本的 Unix 纳秒。`condition` 的 `qty` 为实际提交张数，`order_id` 指向 IOC。无可减量发 `condition_unavailable`，平仓保护不足发 `condition_unprotected`，两者均为零张且无子单。按原键查询 `receipt.stop_end`，可得 `Triggered { qty }`、`NoReducible`、`Unprotected`、`Canceled`、`Closed` 或 `Frozen`。仓位归零或风险冻结可结束多个条件，断线或接到相关账户变更后按快照及原键核对。旧回执无此字段时不推断历史结果。

[结算](../../counter/DESIGN.zh-CN.md#资金费与下币清算)沿用同一版本序列。快照的 `funding` 为累计净收付。`event=funding` 用 `funding_delta` 表达单期有符号微 USDT。`event=delist` 携带实际平仓张数、盈亏和可选的保险补足额。两类变更都没有撮合成交号，断流后按版本重新取快照。

[Bybit 官方客户端](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_websocket_stream.py#L396-L424)按请求号确认单个主题的退订。这里每个上游连接只服务一位用户，订阅寿命由该用户的在线连接决定。一个终端离线时，其他终端仍能收到下一版变更。最后一个终端离线时直接关闭上游连接，协议无需主题、退订请求号或确认帧。

配置与启动命令见[英文说明](DESIGN.md#configuration)。

# USDT 线性永续行情

[English](DESIGN.md) · [配置](example.toml) · [字段与资料](../market-core/DESIGN.zh-CN.md) · [价格](../price-service/DESIGN.zh-CN.md) · [客户端接续](../public-gateway/DESIGN.zh-CN.md) · [持久化](../bar-writer/DESIGN.zh-CN.md)

## 部署

在工作区根目录运行 `cargo build --release --locked --workspace`。四个进程都只接收一个 TOML 文件。按各自的 example.toml 设置环境专用地址、topic 和前缀。合约号须与上币计划一致。每个合约在路由表中只指定一个 `push=true` 的发布实例，所有网关连接该实例。其他副本各自重建，设为 `push=false`，只提供 HTTP 读取和 LocalMarket。换发布实例时先撤旧路由，网关重连后重新取快照。此处采用静态归属，价格单独选主。

```sh
target/release/market-service crates/market-service/example.toml
target/release/price-service crates/price-service/example.toml
target/release/public-gateway crates/public-gateway/example.toml
target/release/bar-writer crates/bar-writer/example.toml
```

各命令单独运行。价格热备使用不同 bind 和相同 etcd 前缀、合约及计算参数。预建两个非压实 topic 和 PostgreSQL 数据库，writer 建表。行情订阅专用 MarketData Learner 的 market_data_addr，合约计划从 admin_addr 读取。做市商仍直连另一台专用 Learner。仅把公开查询和网关 WS 暴露在边缘代理后。内部 feed、gRPC、etcd、数据库和 broker 留在可信网络。示例不含密钥，传输保护和访问控制由部署层提供。

## 订阅与恢复

1. GetContract 经 Leader ReadIndex 确认合约状态和回报水位。在候选节点打开 SubscribeFills，必须先得到不含明细的起始回报号，且覆盖该水位。待开盘空簿可同步，交易资格仍由交易区间决定。
2. 先 Subscribe，再 GetDepth。快照上限 128 MiB。快照已覆盖的更新逐项跳过，剩余项的 first_seq 加批内下标须连续。成交占一个序号，只影响本所最近成交参考。每侧每价位保留最后一个绝对量和笔数。零笔删除，整批生效后才发布。首尾号均包含在内。
3. 唯一公开成交流来自 SubscribeFills。先用库和完整回报追到起点，再读同一条 gRPC 流上的成交。成交的 Event.seq 可以跳过非成交事件。回报和深度无可换算的序号关系。断线重订期间的成交仅进入补齐后的查询视图。客户端重拉 summary 后用 trade_id 去重。冷恢复若已读到更新的库版本，丢弃被它覆盖的流前缀。
4. 每 250 ms 重新核对计划和 Learner 回报水位。回报前进而深度未动才复查深度，允许纯拒单。探测超时 800 ms，静默时重复原始 LocalQuote，时间和序号不变。升主、断流、缺号、计划失效或探测失败先清空可读簿、发 ready=false 并切断推送，再轮换节点。下币结束订阅。短暂失效期间只允许查已落库历史。
5. 价格 K 线独立接收 Prices.Watch。冷启动、换任期或跳号时核对持久化前驱，追平期间最多缓存 4096 条新样本，遇到新缺口再追平。降级期间无有效价格 K 线。数据库不可用时可从 Kafka 的完整前缀重建。无法证明连续时暂停相应视图，盘口与直连价格无须等待。

## 查询

| 路径 | 语义 |
|---|---|
| GET /depth/1?limit=20 | 按最优优先返回两侧，省略 limit 为全簿。未同步返回 503 |
| GET /summary/1 | 交易计划、BBO、最近 512 笔成交、24h Ticker 和价格 K 线就绪标志。null 表示对应视图不可用或窗口内没有成交 |
| GET /bars/1?kind=trade&period=5&limit=100 | trade、index、mark，周期单位分钟。热窗口包含正在形成的桶，按时间升序，最多 1500 根 |
| GET /bars/1?kind=mark&period=1&before=30000000 | 查询 before 指定的 Unix 分钟之前已收盘的分钟线，按所选周期合并，边界独占。取完整高周期时将 before 对齐周期 |
| WS /feed/1 | 内部直连，先快照再有界广播。心跳 500 ms，写超时 1 秒或追不上广播即断开 |

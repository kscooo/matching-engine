# 公有与私有推送

[English](DESIGN.md) · [系统设计](../../DESIGN.zh-CN.md) · [公有推送](public/DESIGN.zh-CN.md) · [私有推送](private/DESIGN.zh-CN.md)

两条链路都维护客户端连接，但数据来源、订阅权限和恢复依据各自独立。公推按合约复用行情，私推按已认证用户复用柜台订阅。两者分别运行和扩容，盘口突发流量与账户通知使用独立的发送队列。

| 进程 | 上游 | 客户端入口 | 断流后如何恢复 |
|---|---|---|---|
| [public-gateway](public/src/lib.rs) | 行情发布者的 `/feed/{id}` 和价格服务 | `/ws/{id}/{tier}`，每条连接选择一个合约和一个档次 | `pro` 先订阅再取 `GET /depth/{id}`，按深度序号衔接。`web` 和 `bbo` 用整包替换 |
| [private-gateway](private/src/main.rs) | 柜台 Leader 的 `/feed/{shard}/{user}` | `/private`，握手时验证会话 | 缓冲增量并取 `GET /account`，只应用快照版本之后连续的用户变更 |

公网入口可以共用域名，按路径转发到两个进程，负责 TLS 和连接配额。行情服务不接收账户变更。柜台按用户分片处理交易，两个推送进程都不接受下单指令。

## 连接方式的取舍

2026-12-30 核对了四家公开接口。以下差异描述客户端连接行为，各平台内部进程如何部署未公开。

| 参考 | 连接行为 |
|---|---|
| [Bybit V5](https://bybit-exchange.github.io/docs/v5/ws/connect) · [pybit 6ca5c9a](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/unified_trading.py#L97-L142) | 线性合约行情、私有订阅和交易指令各有入口。此处沿用公私分连接的做法 |
| [OKX V5](https://www.okx.com/docs-v5/en/#overview-production-trading-services) · [K 线频道](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-candlesticks-channel) | 公有和私有入口分开，K 线走 business。这里由公推发送 K 线 |
| [Binance USDⓈ-M](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Important-WebSocket-Change-Notice) · [Python connector 4a34b44](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/websocket_streams/websocket_streams.py#L51-L56) | 建议高频盘口、常规行情和用户数据分别建连。这里两类行情共用公推进程 |
| [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) · [Python SDK 8d8e554](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/examples/basic_ws.py#L9-L16) | 同一连接可订阅盘口和指定地址的用户数据。这里私推的账户固定由会话决定 |

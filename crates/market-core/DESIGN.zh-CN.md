# 线性永续行情字段

[English](DESIGN.md) · [运行](../market-service/DESIGN.zh-CN.md)

仅处理 USDT 本位线性永续。现货只提供指数输入。交易对由路径中的 contract_id 指定，沿用撮合 u32 编号。外部 JSON 的价格、数量、金额、基点、样本数、纳秒、成交标识和深度序号用十进制字符串。内部沿用有符号 i64 价格、u64 单笔数量、u128 档位总量、u32 笔数。示例合约按柜台规则每价格单位为 1 USDT 每基础单位，一张为 0.001 基础单位。成交额为价格乘张数乘 1000，单位微 USDT。汇总使用大整数。没有额外的产品类型、保证金或币种分支。

| 消费者 | 字段与来源 |
|---|---|
| 盘口与 BBO | bids 降序，asks 升序。price、qty、orders 是撮合绝对档位。快照 seq 与 timestamp_ns 为撮合视图的更新水位与时间。增量 first_seq、last_seq 界定包含成交的更新范围 |
| 成交带 | trade_id 为该合约内原始成交回报号，允许不连续。taker_side 为主动方 Bid 买或 Ask 卖。price、qty、timestamp_ns 是该笔撮合结果。无交易双方标识 |
| 24h Ticker | 取含当前 UTC 分钟的最近 1440 个分钟桶。start_minute 为左边界。high、low、last、volume、turnover 来自有效成交。change_bps 为相对窗口首笔的变化乘 10000 向零截断。整个窗口为空时返回 null |
| 图表 | kind 选成交价、指数价、标记价。minute 为 Unix 分钟起点，period 为分钟数。按事件时刻向下取周期整倍数，左闭右开，相同纳秒按回报号或价格版本排序。open/high/low/close 为首、最高、最低、末样本，count 为样本数。仅成交线有 volume 和 turnover。无样本不造线 |

每类价格的每个周期保留最近 1500 个非空桶，满后覆盖最早项。周期为 1、3、5、10、15、30、60、120、180、240、360、480、720、1440、10080 分钟。高周期用相同顺序合并 1m，周期锚定 Unix 纪元。当前桶可修订。更早的历史按 before 分页查询。

## 协议对照

2026-12-29 核对公开文档、链接中的 SDK 版本和上游源码。SDK 用于核对编解码。内部共识与投递机制均为本项目设计。

- Hyperliquid 的 [订阅](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) 和 [Rust SDK fafdbc2e3e5c](https://github.com/hyperliquid-dex/hyperliquid-rust-sdk/blob/fafdbc2e3e5cc0bf1bda31dc49e2b0317bf6233c/src/ws/sub_structs.rs) 分开盘口、最优档、成交和蜡烛。px/sz/n 对应 price/qty/orders。此处仅推公开成交事实。
- Bybit V5 线性合约的 [深度](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook)、[逐笔](https://bybit-exchange.github.io/docs/v5/websocket/public/trade)、[Ticker](https://bybit-exchange.github.io/docs/v5/websocket/public/ticker)、[K 线](https://bybit-exchange.github.io/docs/v5/websocket/public/kline) 和 [pybit 23c783fd34fc](https://github.com/bybit-exchange/pybit/blob/23c783fd34fc3119a2f95d00e02669a6fccea630/pybit/_websocket_stream.py) 支持快照替换、增量覆盖、主动方和成交量额区分。此处 Ticker 固定分钟边界，成交量以张计。
- OKX V5 SWAP 的 [深度](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)、[逐笔](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-all-trades-channel) 与 [官方工具 7abe885ca150](https://github.com/okx/agent-trade-kit/blob/7abe885ca150cefc4f863f0d4b2240a5629508e9/packages/core/src/tools/market.ts) 区分序列、逐笔和聚合。采用逐笔成交，断层重取快照。
- Binance USDⓈ-M 的 [本地簿衔接](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly) 和 [Python SDK 4a34b44f75c3](https://github.com/binance/binance-connector-python/tree/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/websocket_streams/models) 以 U/u/pu 表示范围与前驱。本系统范围严格连续，前驱等于 first_seq 减一，无须再传。
- [Bybit 订单](https://bybit-exchange.github.io/docs/v5/order/create-order)、[持仓](https://bybit-exchange.github.io/docs/v5/position)、[Hyperliquid 交易](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint)、[OKX 交易](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order)、[Binance 交易](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade) 中的客户单号、类型、有效期、状态、撤改、只减仓、仓位、保证金、杠杆、费率和强平价归账户侧。资金费率有独立的计费口径，此处不从价差推断。公开成交只使用 TradeExecuted，未成交的委托变化只影响盘口。

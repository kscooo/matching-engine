# Public and private WebSockets

[中文](DESIGN.zh-CN.md) · [System design](../../DESIGN.md) · [Public feed](public/DESIGN.md) · [Private feed](private/DESIGN.md)

Both gateways manage client connections. The public gateway shares a feed per contract. The private gateway shares a counter subscription per authenticated user. Separate processes let each scale independently and keep bursts of book updates out of the account notification queues.

| Process | Upstream | Client endpoint | Reconnect procedure |
|---|---|---|---|
| [public-gateway](public/src/lib.rs) | Market publisher at `/feed/{id}` and the price service | `/ws/{id}/{tier}`, one contract and tier per connection | For `pro`, subscribe before fetching `GET /depth/{id}` and align by depth sequence. Replace `web` and `bbo` views with each snapshot |
| [private-gateway](private/src/main.rs) | Counter leader at `/feed/{shard}/{user}` | `/private` with session authentication at handshake | Buffer updates, fetch `GET /account` and apply contiguous user versions after the snapshot |

An edge proxy can route both paths under one hostname and handle TLS and connection quotas. Account updates bypass market data. The counter handles trading by user shard. Neither gateway accepts trading commands.

## Connection choices

The public interfaces reviewed on 2026-12-30 describe client behavior. They do not establish how the venues deploy their internal services.

| Reference | Client behavior |
|---|---|
| [Bybit V5](https://bybit-exchange.github.io/docs/v5/ws/connect) · [pybit 6ca5c9a](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/unified_trading.py#L97-L142) | Linear market data, private feeds and order entry have distinct endpoints. We also separate public and private connections |
| [OKX V5](https://www.okx.com/docs-v5/en/#overview-production-trading-services) · [Candlesticks](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-candlesticks-channel) | Public and private endpoints are separate. Candles use the business endpoint. Our public gateway carries candles |
| [Binance USDⓈ-M](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Important-WebSocket-Change-Notice) · [Python connector 4a34b44](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/websocket_streams/websocket_streams.py#L51-L56) | Binance recommends separate sessions for high-frequency books, regular market data and user feeds. Our public gateway serves both market data categories |
| [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) · [Python SDK 8d8e554](https://github.com/hyperliquid-dex/hyperliquid-python-sdk/blob/8d8e554faf30b53be91deb69679aba4ee8cdf626/examples/basic_ws.py#L9-L16) | One connection can subscribe to books and address-specific user data. Our private gateway derives the user from the session |

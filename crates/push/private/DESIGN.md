# Private updates and reconnects

[中文](DESIGN.zh-CN.md) · [Counter protocol and venue mapping](../../counter/DESIGN.md)

With `risk` enabled, see [isolated and cross margin](../../counter/risk/DESIGN.md) and [cross-shard ADL](../../adl/DESIGN.md). Account snapshots include `risk` and expose lock scopes only. Private transfer updates include settled price, quantity and PnL. The following describes base mode.

The gateway resolves `Authorization: Bearer <session>` through a protected local session map. Issue opaque random tokens separately from the upstream credential. Restart to rotate them. Terminate TLS at a trusted edge and isolate all counter ports. Query parameters and client messages cannot select a different user.

1. Connect to `/private`. The first connection for a user subscribes to `/feed/{shard}/{user}` on the counter leader with `upstream_token`. Subscription and initial version observation are atomic at the source. Other sessions share that upstream until the last connection leaves. There is no source queue for offline users.
2. The `ready=true` greeting reports `user_id`, `shard`, `log_index` and `version`. One Raft batch may advance a user's version several times. Buffer changes and request `GET /account` with the same token. Discard changes through the returned version and apply the following versions consecutively. Optional `client_id` retrieves the corresponding receipt. The snapshot includes available funds, holds, cumulative fees, realized PnL, locks, net positions and active orders keyed by order ID.
3. `change` supplies updated balances, fees, affected order and position. `qty` is the total and `filled` the cumulative amount. `fill` contains only this user's execution price, size, maker flag, timestamp, contract sequence, fee and realized PnL. Other reports use `event_seq`. `event` distinguishes request actions, resting acknowledgements, amendments and locks. `end` indicates a terminal order and may accompany the last fill. A freeze first pushes the unsent orders it ends. Orders carry `client_id` and `updated_ns`. Use the counter's units and parse 64-bit numbers losslessly. Trusted callers can retrieve terminal orders and their fills through the [counter history query](../../history/DESIGN.md#pagination).
4. The gateway validates identity, shard, version continuity and heartbeats. Both levels have 256-entry broadcast buffers. Slow connections, gaps, lost upstream or quorum loss require reconnect and reconciliation. Push is transient. Network writes cannot block consensus.

[Clearing](../../counter/DESIGN.md#funding-and-delisting) uses the same version sequence. Snapshot `funding` is cumulative. A `funding` event reports signed `funding_delta` in micro-USDT for a single period. A `delist` close reports lots, PnL and any insurance coverage. Both omit execution IDs. Reconcile against a fresh snapshot on reconnect.

[Bybit’s client](https://github.com/bybit-exchange/pybit/blob/6ca5c9a7afeda8d1af764880de513ef415be2897/pybit/_websocket_stream.py#L396-L424) tracks unsubscribe acknowledgements by request ID for individual topics. Each upstream socket here serves one user. A disconnect leaves the other sessions subscribed. The last disconnect closes the upstream socket, so this protocol needs no topic selector or unsubscribe exchange.

## Configuration

Run `target/release/private-gateway gateway.json` after the [counter](../../counter/DESIGN.md#deployment) is available. Use the same shard count and gateway credential as the counter. Replace both placeholders.

```json
{
  "bind":"127.0.0.1:8406",
  "shards":2,
  "peers":["127.0.0.1:8401","127.0.0.1:8402","127.0.0.1:8403"],
  "upstream_token":"<gateway-secret>",
  "sessions":{"<session>":42}
}
```

# Public WebSocket

[中文](DESIGN.zh-CN.md) · [Configuration](example.toml) · [Fields](../market-core/DESIGN.md)

Each instance connects to one /feed publisher per contract and directly to the pricing pair. Gateways have no consumer group or disk cursor. Scale by connection count. Subscriptions require a snapshot. On EOF, gap, two seconds of silence or reset, depth returns 503 and readers disconnect. Provide TLS, quotas and routing at the edge.

Binary WS messages carry UTF-8 JSON with a type discriminator. Professional and Web tiers share trades, ticker, bars, ready and price. Ready tracks recovery of trades and prices views. Price exposes only sample time, index and mark. A missing mark is unavailable. A disconnected stream yields a null price. Account data, internal epochs and source counts remain private.

| Path | Behavior |
|---|---|
| /ws/1/pro | Register a cursor before handshake. Immediate delta coalesces the final absolute value per side and price. Empty changes advance sequence too. Send trades per batch |
| /ws/1/web | Initial snapshot then full top 20 on change every 50–100 ms. first_seq through seq is inclusive. Batch trades per window, flushing early at 4096 trades. Coalesce prices and send degradation immediately |
| /ws/1/bbo | One level per side on join and whenever the best price, quantity or order count changes. Sequences may skip |

Professional clients buffer WS frames before fetching a full GET /depth/1 at S. Discard ranges ending at or below S. The first uncovered range must satisfy first_seq ≤ S+1 ≤ last_seq. Apply absolute levels and delete on zero orders. Reapplying the final value of a touched level is safe when the snapshot splits a range. Require subsequent first_seq to equal the previous last_seq plus one. Restart on gaps, regression or reconnect. Replace Web and BBO views wholesale. Refresh recent trades via summary after disconnect.

A single writer per tier and contract publishes an immutable sequence and serialized Bytes through ArcSwap in a power-of-two ring. It advances the head with Release ordering and notifies waiters. Each reader has one cursor. Create the notification future before checking the head with Acquire, retain the slot reference, then recheck generation and distance. The Arc keeps in-flight bytes alive during overwrite. Slot publication is constant cost. Waking readers and sending data scale with connections. Close on overwrite, reset or one-second write timeout.

The market publisher encodes each live update once. Gateways reuse those bytes across rings. On join, Web and professional readers register their cursors and receive any available view readiness, ticker and latest bars. Losing readiness clears the corresponding cache. Fetch recent trades through summary. Catch-up writes up to 64 separate frames per flush.

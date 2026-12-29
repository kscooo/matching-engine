# Internal price streams

[中文](DESIGN.zh-CN.md) · [Protocol](proto/prices.proto) · [Calculation](../price-service/DESIGN.md)

Subscribe by contract_id in cex.prices.v1. Prices use the matching contract's integer unit. LocalMarket.Watch carries optional bid and ask, the depth update_seq and the snapshot or last update timestamp_ns in Unix nanoseconds. Optional last and last_trade_ns carry a separate trade observation and its event time. Idle probes can repeat a quote with unchanged time. A synchronized empty book has ready=true. Disconnects or invalidation set it to false. Warm-up can precede trading. Admission still checks the schedule.

Prices.Watch goes straight to the owner and starts with its current sample. epoch is the lock creation revision, seq starts at one, timestamp_ns is sample time, index_price is for display, mark_price is the risk reference and valid_sources is the filtered count. status is Live or Degraded. Missing fields differ from zero. Unknown status is unusable. Intermediate versions can coalesce.

The counter and liquidation scanner independently retain a receiver from `price_api::follow(&endpoints, contract_id, ttl)`. At decision time call `receiver.borrow().as_ref().and_then(|p| p.risk_mark(price_api::now_ns(), ttl))`. Require a strictly increasing (epoch, seq), nondecreasing time, no future timestamp and age below ttl. Disconnect clears availability while retaining the high watermark. Reconnect after 100 ms. Set ttl above the sample interval within the risk budget. Require Live, two or more sources and positive index and mark. Pause new decisions until another valid sample and recheck both price and version on execution. History rebuilds charts only.

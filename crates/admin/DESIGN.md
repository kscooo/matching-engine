# Contract listing and delisting

[中文](DESIGN.zh-CN.md) · [System design](../../DESIGN.md) · [Matching implementation](../matching/raft/src/contract_admin.rs)

`admin/` documents contract management. An external operator or service initiates these actions. The workspace has no standalone administration binary.

The operator coordinates contract IDs and trading schedules across matching, the counter and market data. [ContractAdmin](../matching/protocol/proto/contract_admin.proto) confirms only this group's commit and application. Start `ListContract` at revision 0. Retrying the same plan is safe. To reschedule, call `GetContract` and pass its `revision`. Only times may change. Opening locks at open and closing locks at expiry.

The window is `[open_at_ns, close_at_ns)`, open immediately and indefinitely by default. Pending books accept subscriptions. The leader checks on enqueue and batching. Replicas recheck log time and return `ContractNotOpen` outside the window. The leader checks expiry every 100 ms, logs delistings and catches up after restart or failover. Rescheduling can invalidate a queued expiry.

`GetContract.timestamp_ns` gives the monotonic time already applied to the book. For funding on a quiet market the counter calls `FenceContract`. The matching leader timestamps and commits an empty batch. Later events are at least that recent. Retries advance neither the report sequence nor the listing revision. No orders, trades or depth updates are emitted.

Expiry sets `CLOSING` until all orders are canceled, then `DELISTED`. Emergency `DelistContract` also works before opening. Expect one `ContractDelisted` cancellation per resting order. The first delisting persists the earlier of the scheduled and actual stop as `delisted_at_ns`, and the sequence after all cancellations as `delisted_seq`. Read both via `GetContract`. Later rejections only advance `last_seq`. Consume through the cancellation boundary before [closing residual positions](../counter/DESIGN.md#funding-and-delisting). Other contracts in the group wait. Relisting or changing rules needs a new ID.

# Contract listing and delisting

[中文](DESIGN.zh-CN.md) · [System design](../../DESIGN.md) · [Matching implementation](../matching/raft/src/contract_admin.rs)

`admin/` documents contract management. An external operator or service initiates these actions. The workspace has no standalone administration binary.

The operator coordinates contract IDs and trading schedules across matching, the counter and market data. [ContractAdmin](../matching/protocol/proto/contract_admin.proto) confirms only this group's commit and application. Start `ListContract` at revision 0. Retrying the same plan is safe. To reschedule, call `GetContract` and pass its `revision`. Trading hours can change and funding can be enabled once. Opening locks at open and closing locks at expiry.

The window is `[open_at_ns, close_at_ns)`, open immediately and indefinitely by default. Pending books accept subscriptions. The leader checks on enqueue and batching. Replicas recheck log time and return `ContractNotOpen` outside the window. The leader checks expiry every 100 ms, logs delistings and catches up after restart or failover. Rescheduling can invalidate a queued expiry.

The listing service supplies `ContractRules.funding` through Raft. An existing listing can enable the schedule once using the current revision. The first payment must be in the future and at or after opening. Once enabled, `ListContract` cannot replace or remove the funding schedule. See [funding terms and venue sources](../counter/DESIGN.md#funding-and-delisting) for the field definitions. Matching orders the cut and carries the terms. The counter computes the realized rate and cash flows.

Derive the next period from the monotonic applied book time `GetContract.timestamp_ns`. Before executing a batch, emit one `Funding` for each due T in order. Each takes a contract `seq` at T before fills at T and carries interval seconds, interest and cap for validation. Funding emits no orders, trades or depth updates. On quiet markets the leader checks every 100 ms and commits an empty batch when due. Elections, restored snapshots and repeated empty batches use the same applied time. The legacy `FenceContract` RPC remains available. Counters need no timer RPC. A stop at T skips funding at T and preserves earlier periods.

## Online risk tiers

Use `exchange.v1.ContractAdmin` at the matching server's `admin_addr` for contracts with risk enabled. Before the first edit upgrade every matching replica, event consumer, counter and scanner. Check that every shard has the contract's risk policy and report stream. Retain the startup policy and `leverage.meta` for recovery. A direct downgrade after a new log entry is unsupported.

1. Read `GetContract.revision`. Absent `risk_tiers` means that the counter's startup table still applies at risk revision 0. Read the effective table through the counter's contract-specific account query. Replace all rows with `SetRiskTiers`. This Protobuf JSON example uses micro-USDT.

```json
{
  "contractId": 1,
  "expectedRevision": "42",
  "tiers": [
    {"cap": "300000000000", "bps": 500, "maxLeverage": 10},
    {"cap": "1000000000000000", "bps": 1000, "maxLeverage": 5}
  ]
}
```

2. Supply 1 to 128 rows. Positive inclusive notional caps increase strictly, covering at least 10¹⁵ micro-USDT at the maximum price and quantity. The positive integer `max_leverage` never increases. Maintenance `bps` ranges from 1 to 5000 and never decreases. Starting at zero, add the previous cap times the rate increase divided by 10000 to the previous deduction. Use signed 128-bit intermediates and require exact micro-USDT. Matching and counters share validation. The second deduction above is 15000 USDT.
3. Tier, trading window and funding edits share the management revision. A zero revision or invalid rows yield `INVALID_ARGUMENT`, an unknown contract yields `NOT_FOUND`, and conflicts or closed contracts yield `FAILED_PRECONDITION`. An identical table accepts a previous positive revision without emitting another event. Read back after a timeout. Restore a previous table by submitting it against the current revision.
4. Matching advances the book clock, emits any due funding instructions, then emits one sequenced `RiskTiers` with the entire table. Both revisions become the log index. Later scheduling changes advance only the management revision. An identical retry may return a different `log_index`. Use `risk_tiers.revision` from the readback. Each shard independently [rechecks positions and orders](../counter/DESIGN.md#online-tier-changes). The reply confirms matching commit. Check `risk.revision` and report progress on each shard and await terminal events for cancellations.

## Online interval changes

Use `exchange.v1.ContractAdmin` on the matching server's `admin_addr`. Read the contract's active `rules.funding`, `revision` and `next_funding_ns` via `GetContract`. The last field is the earliest unissued cut T in Unix nanoseconds according to applied book time. It is absent if funding is disabled or no further cut precedes delisting. Read each shard separately for posting progress.

1. Before T call `SetFundingInterval` with `contract_id`, `expected_revision = revision`, `after_ns = T` and `interval_secs` from 1 through 86400 whole seconds. The leader timestamps the request in the same Raft entry. Application checks the revision, cut, time limits and arithmetic overflow. A conflict, expired or missed T returns `FAILED_PRECONDITION`. Read back the plan before retrying. Never retarget a stale request to a later period automatically.
2. Each book retains only `pending_interval_secs` tied to its next unissued cut. A retry of the same target before T leaves the revision unchanged. With the latest revision replace the pending interval, or cancel by setting the active value. An effective edit sets `revision` to its log index. The reply's `log_index` identifies this write. Read the revision after a retry. Editing leaves book time and event sequence unchanged. Delisting at or before T clears the pending interval.
3. Issue the old period once at T. Only a transition adds `next_interval_secs` to that same `Funding` event. Update `rules.funding.interval_secs`, set `first_ns` to the first payment of the new phase at T plus the new interval and clear the pending value. Per-period interest, cap and administrative revision stay unchanged. Snapshots preserve the active phase and pending interval. Catch-up recomputes each next cut. Changing from eight to four hours before an 08:00 payment preserves 08:00 and schedules the next payment at 12:00.

## Delisting

Expiry sets `CLOSING` until all orders are canceled, then `DELISTED`. Emergency `DelistContract` also works before opening. Expect one `ContractDelisted` cancellation per resting order. The first delisting persists the earlier of the scheduled and actual stop as `delisted_at_ns`, and the sequence after all cancellations as `delisted_seq`. Read both via `GetContract`. Later rejections only advance `last_seq`. Consume through the cancellation boundary before [closing residual positions](../counter/DESIGN.md#funding-and-delisting). Other contracts in the group wait. Relisting or changing trading rules outside the supported edits needs a new ID.

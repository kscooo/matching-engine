# Linear perpetual accounting

[中文](DESIGN.zh-CN.md) · [Counter and venue mapping](../DESIGN.md)

The counter, authoritative review and scan replicas call the same pure integer functions with the same parameters and marks. The following constants define this USDT linear perpetual contract.

| Input or result | Source, unit and consumer |
|---|---|
| `price` and `mark` | Execution, protection or mark price in integral USDT per BTC, `i64` from 1 through 1,000,000. The price increment is `tick` |
| `qty` and `lots` | One contract represents 0.001 BTC. Unsigned `u64` order size and signed `i64` net position, positive long, negative short, absolute limit 1,000,000. `step` sets the quantity increment and `liquidity` caps one tier reduction |
| `amount`, `cost` and `pnl` | Signed `i64` micro-USDT. Notional equals price times contracts times 1,000. Marked PnL equals marked notional less basis, multiplied by position sign. Closing a fraction allocates basis and posted margin pro rata, rounding down and taking the residual on the last close |
| `initial` and `charge` | One basis point is 1/10,000. For nonnegative basis C and positive integer leverage L, initial margin is ceil(C / L) in micro-USDT. Maker and taker default to 2 and 5 bp per execution. Multiply nonnegative amounts by rates in `i128` and round up to a micro-USDT. Reserve taker fees per lot to cover fragmented fills |
| `Rules` and `Table` | Contract IDs select versioned controls. `fixed_mm` enables fixed maintenance and disables tier reductions. The maker rate cannot exceed the taker rate |
| `Tier` | First inclusive `cap`. Maintenance equals rounded-up notional times `bps` less `deduction`. Both cap and deduction use micro-USDT. Positive integer `max_leverage` defaults to 10. Validation checks continuity, nondecreasing rates, nonincreasing leverage limits and coverage through maximum exposure |
| `lower` | Size to reduce toward the previous tier. Round retained size down to the increment and limit the cut by available liquidity. An absent partial cut leaves the decision to risk management |

The default maintenance schedule charges 5% through 300,000 USDT and 10% less 15,000 USDT above it. A flat position needs zero maintenance. New opening risk consumes net unrealized losses without spending gains. Validate custom tables with `Rules::validate`. Checked ledger arithmetic rejects overflow. A price update alone makes no journal entry. Liquidation price solving, funding rates and funding transfers belong to separate decisions.

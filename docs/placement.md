# Placement

The brain decides which machines to run every 10 seconds. For each workload it covers
`target_concurrency` slots, summed over all enabled regions, at the lowest **effective
cost**, and launches or releases spot instances to match.

## Effective cost

For each region and instance type the brain takes the zone with the lowest risk-adjusted
price, then scores one instance as

```
spot price
  x (1 + placement.interruption_weight x interruption rate the cloud gives)
  / machines.closed_stock_weight            (only for closed_with_stock offerings)
  x (1 + placement.stability_weight x reclaims per day we have seen)
  / region preference_weight
```

and picks the cheapest set of machines that covers the target. The real bill is the plain
spot price; the other factors only steer the choice.

| Setting | Range | What it does |
| --- | --- | --- |
| `regions[].preference_weight` | > 0 | Above 1 favors a region, below 1 avoids it. |
| `regions[].max_instances` | ≥ 0 | Instances one region may hold, all workloads together. |
| `placement.stability_weight` | ≥ 0 | Penalty per reclaim per day, counted from our own instances. Needs a few instance-days of history. |
| `placement.interruption_weight` | ≥ 0 | Penalty for the interruption rate the cloud publishes (Alibaba Cloud: `DescribeSpotAdvice`), known before we ever ran there. 5 doubles the cost of a zone at 20%. |
| `machines.closed_stock_weight` | 0 to 1 | Offerings the cloud still has but will not restock. 0 never launches them, 0.5 counts them at twice the price, 1 treats them like the rest. Sold-out offerings are never used. |
| `machines.max_interruption_rate` | 0 to 1 or null | Hard cap on the published interruption rate. |
| `workloads[].spread_regions` | bool | Put the workload in at least two regions. Needs two enabled regions. |
| `workloads[].region_balance` | 0 to 1 | Cap one region's share, see below. Needs two enabled regions. |

## Balancing regions

By cost alone the plan fills the cheapest region and puts as little as it must elsewhere:
with `spread_regions`, a target of 20 may become one 18-slot machine in one region and one
5-slot machine in the other. `region_balance` caps what one region may hold at

```
ceil(target_concurrency x (1 - region_balance / 2))   slots of real capacity
```

| `region_balance` | Most slots in one region, target 20 |
| --- | --- |
| 0 | no cap |
| 0.4 | 16 |
| 1 | 10, so 10 + 10 |

Within the cap the plan is still the cheapest. The cap counts the slots the machines really
have, so a region cannot take a machine bigger than the cap. When the regions cannot fit
the target under the cap (`max_instances`, budget, small targets with big machines), the
plan covers what it can and says so.

## Rules the plan always keeps

- At least two machines per workload, so one reclaim never takes it to zero.
- At most two instance types per region per workload.
- Rounded up to whole machines, never doubled for redundancy.
- Within `budget.max_per_hour`; when the target cannot be met, the plan covers as much as
  it can at the lowest cost and says why (`GET /placement/plan`).

`GET /placement/candidates` lists every scored offering with its `risk_factor` and stock,
and `POST /placement/sizing` tries a slot count before you commit to it.

## What a reclaim costs

Alibaba Cloud gives five minutes of notice. The gateway stops sending new work to the
instance at once, the brain launches a replacement right away (21 seconds from launch to
taking work on a prebuilt image), and the old instance finishes in-flight work. One reclaim
therefore costs nothing but the slots of that machine for well under a minute. What it
does not cover:

- several instances of the same type and zone reclaimed together, when the replacement
  type is short too: raise `interruption_weight`, lower `closed_stock_weight`, or set
  `spread_regions`;
- instances that disappear with no notice (`termination_reason: lost`);
- sticky sessions longer than the notice.

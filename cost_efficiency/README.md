# Cost and performance

**Codename:** `cost_efficiency`

This experiment corresponds to `Figure 8`. It takes ~5 mins to run a single data point and ~3 hours to run all 39.

## Overview

In this experiment, we vary only how one of the inference tenants bids: with spot bidding (`spot`), on-demand (`ondemand`), or with one of ten budgets (`m0.096` to `m2.308`, as multiples of its base budget). The other tenants and the cluster are the same as for ratio 1.5 in [subscription_ratio](../subscription_ratio/README.md), under LaissezCloud. Each runs with 3 seeds. `fcfs` is the tenant running alone.

## Running Experiments

```bash
# In the repository root
$ ./lc run cost_efficiency
```

To run one budget, including the required baselines:

```bash
$ ./lc run cost_efficiency --filter 'm1.000/*' --filter 'fcfs/*'
```

## Processing Output

```bash
$ ./lc plot cost_efficiency --data cost_efficiency/out
```

This generates `cost_efficiency.dat` and `cost_efficiency.pdf`.

Our results in `updated/`, retention and spend of the tenant, mean of 3 seeds:

| | Retention | Spend ($) |
| --- | --- | --- |
| `spot` | 0.128 | 262 |
| `ondemand` | 0.810 | 4,189 |
| `m0.096` | 0.059 | 135 |
| `m0.192` | 0.102 | 268 |
| `m0.289` | 0.156 | 404 |
| `m0.385` | 0.196 | 538 |
| `m0.577` | 0.766 | 2,417 |
| `m0.769` | 0.825 | 2,926 |
| `m1.000` | 0.955 | 3,497 |
| `m1.231` | 0.955 | 3,488 |
| `m1.539` | 0.961 | 3,727 |
| `m2.308` | 0.927 | 3,781 |

With the four smallest budgets, the tenant runs in only one of the 3 seeds.

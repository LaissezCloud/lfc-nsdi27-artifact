# Cost and performance

**Codename:** `cost_efficiency`

This experiment corresponds to `Figure 8`. It takes ~5 mins to run a single data point and ~4 hours to run all 45.

## Overview

In this experiment, we vary only how one of the inference tenants bids: with spot bidding (`spot`), on-demand (`ondemand`), or with one of twelve budgets (`m0.048` to `m2.308`, as multiples of its base budget). The other tenants and the cluster are the same as for ratio 1.5 in [subscription_ratio](../subscription_ratio/README.md), under LaissezCloud. Each runs with 3 seeds. `fcfs` is the tenant running alone.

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
| `spot` | 0.133 | 270 |
| `ondemand` | 0.810 | 4,194 |
| `m0.048` | 0.108 | 202 |
| `m0.072` | 0.168 | 295 |
| `m0.096` | 0.199 | 402 |
| `m0.192` | 0.378 | 805 |
| `m0.289` | 0.525 | 1,212 |
| `m0.385` | 0.577 | 1,537 |
| `m0.577` | 0.743 | 2,074 |
| `m0.769` | 0.770 | 2,439 |
| `m1.000` | 0.955 | 3,530 |
| `m1.231` | 0.955 | 3,531 |
| `m1.539` | 0.955 | 3,497 |
| `m2.308` | 0.955 | 3,495 |

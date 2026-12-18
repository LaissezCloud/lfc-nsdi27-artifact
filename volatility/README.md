# Market volatility

**Codename:** `volatility`

This experiment corresponds to `Figure 15`. It takes ~2-4 mins to run a single data point and ~5 hours to run all 99.

## Overview

In this experiment, we vary how much a bid may increase per update, from $0.01 to $1.0 (`lfc-clip*`). `lfc` has no limit. The tenants and the cluster are the same as for ratio 1.5 in [subscription_ratio](../subscription_ratio/README.md), with 3 seeds.

## Running Experiments

```bash
# In the repository root
$ ./lc run volatility
```

To run one limit, including the required baselines:

```bash
$ ./lc run volatility --filter 'lfc-clip0.1/*' --filter 'fcfs/baseline_*'
```

## Processing Output

```bash
$ ./lc plot volatility --data volatility/out
```

This generates `volatility.dat` and `volatility.pdf`.

In our results in `updated/`, mean retention is 0.73-0.82 (0.75 without a limit), compared to 0.60 for FCFS and 0.66 for FCFS-P.

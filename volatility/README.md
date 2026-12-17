# Market volatility

**Codename:** `volatility`

This experiment corresponds to `Figure 15`. It takes ~2-4 mins to run a single data point and ~4 hours to run all 84.

## Overview

In this experiment, we vary how much a bid may increase per update, from $0.2 to $5.6 in steps of $0.6 (`lfc-clip*`). `lfc` has no limit. The setup is the same as for ratio 1.5 in [subscription_ratio](../subscription_ratio/README.md), with 3 seeds.

## Running Experiments

```bash
# In the repository root
$ ./lc run volatility
```

To run one limit, including the required baselines:

```bash
$ ./lc run volatility --filter 'lfc-clip4.4/*' --filter 'fcfs/baseline_*'
```

## Processing Output

```bash
$ ./lc plot volatility --data volatility/out
```

This generates `volatility.dat` and `volatility.pdf`.

In our results in `updated/`, mean retention is 0.80-0.82 (0.80 without a limit), compared to 0.57 for FCFS and 0.65 for FCFS-P.

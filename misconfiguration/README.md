# Tenant misconfiguration

**Codename:** `misconfiguration`

This experiment corresponds to `Figure 14`. It takes ~2-4 mins to run a single data point and ~6 hours to run all 108.

## Overview

In this experiment, tenants bid with a wrong estimate of their reconfiguration overhead, from -20% to +20% in steps of 2%, while the true overhead stays the same. The setup is the same as for ratio 1.5 in [subscription_ratio](../subscription_ratio/README.md), with 3 seeds.

## Running Experiments

```bash
# In the repository root
$ ./lc run misconfiguration
```

To run one estimate (here -4%), including the required baselines:

```bash
$ ./lc run misconfiguration --filter 'lfc-p0.96/*' --filter 'fcfs/*'
```

## Processing Output

```bash
$ ./lc plot misconfiguration --data misconfiguration/out
```

This generates `misconfiguration.dat` and `misconfiguration.pdf`.

In our results in `updated/`, mean retention is 0.78-0.82 (0.80 without an error).

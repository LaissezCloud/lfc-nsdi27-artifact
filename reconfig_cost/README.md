# Reconfiguration overhead

**Codename:** `reconfig_cost`

This experiment corresponds to `Figure 12`. It takes ~2-4 mins to run a single data point and ~10 hours to run all 270. We suggest choosing only a few data points to run depending on the available time. `paper_plotted/` contains the data plotted in the paper.

## Overview

In this experiment, we scale the reconfiguration overhead of all tenants by 0, 0.5, 1, 2 and 3. The setup is the same as for ratio 1.5 in [subscription_ratio](../subscription_ratio/README.md), with 3 seeds under `lfc`, `fcfs` and `fcfs-preempt`.

## Running Experiments

```bash
# In the repository root
$ ./lc run reconfig_cost
```

To run one multiplier for LaissezCloud, including the required baselines:

```bash
$ ./lc run reconfig_cost --filter 'lfc-s3/*' --filter 'fcfs-s3/baseline_*'
```

## Processing Output

```bash
$ ./lc plot reconfig_cost --data reconfig_cost/out
```

This generates `reconfig_cost.dat` and `reconfig_cost.pdf`. The graph shows LaissezCloud as in the paper; the data file also includes the baselines.

Our results in `updated/`, mean retention:

| Multiplier | 0 | 0.5 | 1 | 2 | 3 |
| --- | --- | --- | --- | --- | --- |
| LaissezCloud | 0.890 | 0.885 | 0.799 | 0.730 | 0.715 |
| FCFS | 0.600 | 0.642 | 0.582 | 0.622 | 0.617 |
| FCFS-P | 0.745 | 0.656 | 0.681 | 0.598 | 0.614 |

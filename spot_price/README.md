# Operator floor price

**Codename:** `spot_price`

This experiment corresponds to `Figure 13`. It takes ~2-4 mins to run a single data point and ~3.5 hours to run all 72.

## Overview

In this experiment, we vary the spot price between 0.10, 0.20, 0.35 and 0.50 of the on-demand price. For LaissezCloud (`lfc-s*`) this is the floor price of the operator, and for FCFS-P (`fcfs-preempt-s*`) the price for preemptible tenants. FCFS (`fcfs`) does not depend on it. The setup is the same as for ratio 1.5 in [subscription_ratio](../subscription_ratio/README.md), with 3 seeds.

## Running Experiments

```bash
# In the repository root
$ ./lc run spot_price
```

To run one spot price, including the required baselines:

```bash
$ ./lc run spot_price --filter '*-s050/*' --filter 'fcfs/*'
```

## Processing Output

```bash
$ ./lc plot spot_price --data spot_price/out
```

This generates `spot_price.dat` and `spot_price.pdf` (`spot_price/out` can be replaced with `paper` to process the data used in the paper instead).

In our results in `updated/`, mean retention is 0.78-0.80 for LaissezCloud, 0.59 for FCFS and 0.62-0.68 for FCFS-P. Operator revenue is $30,400-33,000 for LaissezCloud, $12,800 for FCFS and $12,500-12,900 for FCFS-P.

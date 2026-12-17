# Operator power steering

**Codename:** `power_steering`

This experiment corresponds to `Figure 10`. It takes ~11 mins to run a single data point and ~2 hours to run all 12.

## Overview

In this experiment, two batch tenants and one training tenant run on two rows of four H100 nodes. The operator replays the power utilization of two PDUs from Google PowerData 2019, and raises the floor price of a row with its utilization. The tenants have 10x the default work so that they run through the power event, and `derive_settings.py` computes the price function from the trace.

There are four configurations: `power` is the experiment, `nopower` has no power price, `swapped` exchanges the traces of the two rows, and `fcfs` is FCFS.

## Running Experiments

```bash
# In the repository root
$ ./lc run power_steering --reps 3
```

## Processing Output

```bash
$ ./lc plot power_steering --data power_steering/out
```

This generates `power_steering_<name>.pdf` for the median of the repetitions, and `power_steering_repeats.txt` with all repetitions.

In our results in `updated/`, the tenants spend 7-8% of their node time in the more expensive row in `power` and 8-9% in `swapped`, compared to 50-64% in `nopower` and 72% in `fcfs`.

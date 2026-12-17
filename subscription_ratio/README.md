# Retention under oversubscription

**Codename:** `subscription_ratio`

This experiment corresponds to `Figure 6`. It takes ~2 mins to run a single alone-run and ~4 mins to run a single shared run, and ~4 hours to run all 90 data points one at a time. We suggest choosing only a few data points to run depending on the available time.

## Overview

In this experiment, batch, inference and training tenants share 4 H100 nodes (in one scale-up domain) and 2 A100 nodes at three ratios of what the tenants need to what the cluster supplies: 1.0, 1.5 and 2.0. At 1.0 there are 6 batch jobs, 2 training jobs and 2 inference services; at 1.5 and 2.0 there are 1.5 and 2 times as many of each. Batch jobs arrive at tick 0 and must finish by tick 1850; training jobs (H100 only, up to 2 nodes) arrive at about tick 100 or 550 and have 360 ticks; inference services arrive between tick 100 and 200 and run for 750 ticks. Batch jobs can use up to 4 nodes, and batch and training jobs also request a node that the deadline does not require if they finish sooner with it within their budget. Each tenant's budget is 1.3 times the on-demand cost of 1 H100 (batch job), 2 H100 (training job) or 3 H100 (inference service) over its whole horizon. We run each ratio with 3 seeds under LaissezCloud (`lfc`), FCFS (`fcfs`) and FCFS-P (`fcfs-preempt`), and ratio 1.0 also under `fcfs-spot`, where each tenant selects the cheaper of on-demand and preemptible spot nodes that still meets its deadline. Retention is the goal attainment of a tenant divided by its goal attainment when running alone under FCFS with the same seed (`baseline_*`), capped at 1.

The ratio is the number of nodes the tenants need at the busiest tick divided by the 6 nodes. An inference service needs 1 H100 for 780 ticks after it arrives, and a training job needs up to 2 H100 for 380 ticks (685 node-ticks), including the start of its nodes. A batch job needs 1 H100 for 680 ticks (or 1 A100 for 1080), so it needs a node from tick 1170 at the latest. With these needs, the busiest tick is 1170 for every seed, and the ratios are exactly 1.0, 1.5 and 2.0.

## Running Experiments

```bash
# In the repository root
$ ./lc run subscription_ratio
```

To run one seed at one ratio, including the required baselines:

```bash
$ ./lc run subscription_ratio --filter 'fcfs/baseline_run_001_*' --filter '*/exp_ratio_1_0_run_001_*'
```

Each tenant and each run gets its own Docker network, so a run at ratio 2.0 needs 21 networks. With Docker's default address pools (about 30 networks), runs at 1.5 and 2.0 fail with `could not find an available, non-overlapping IPv4 address pool` when two run at the same time; use `--parallel 1` for them, or add address pools (`default-address-pools` in `/etc/docker/daemon.json`).

## Processing Output

```bash
$ ./lc plot subscription_ratio --data subscription_ratio/out
```

This generates `subscription_ratio.dat` and `subscription_ratio.pdf`.

Our results in `updated/`, mean retention:

| Ratio | LaissezCloud | FCFS | FCFS-P | FCFS-spot |
| --- | --- | --- | --- | --- |
| 1.0 | 0.984 | 0.725 | 0.724 | 0.782 |
| 1.5 | 0.802 | 0.586 | 0.647 |  |
| 2.0 | 0.640 | 0.516 | 0.530 |  |

LaissezCloud is ahead of FCFS and FCFS-P at every ratio and for every seed.

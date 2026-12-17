# Market scalability

**Codename:** `scalability`

This experiment corresponds to `Figure 11`. It takes 6-30 seconds to run a single data point and ~1 hour to run all with 3 repetitions.

The results depend on the machine. Please run this experiment on an otherwise idle machine.

## Overview

In this experiment, we measure the market with wrk for 5 seconds per data point, throughput with 80 connections and latency with 5 connections, for one tree with 1 to 16,384 nodes and three operations: buying "anywhere" (`buy`), selling to the earliest matching buy (`sell`) and cancelling a buy (`cancel`).

The market keeps the order books of the tree in one array (market flag `-arrayTree`), which is only used in this experiment.

## Running Experiments

```bash
# In the repository root
$ python3 scalability/run.py run --reps 3
```

To run a single data point:

```bash
$ python3 scalability/run.py run --ops buy --sizes 1024
```

## Processing Output

The results are stored in `scalability/out/<time>/`.

```bash
$ ./lc plot scalability --data scalability/out/<time>
```

This generates `scalability.dat` and `scalability.pdf`.

Our results in `updated/`, on 2x Intel Xeon Gold 6152, in requests per second:

| | `buy` | `sell` | `cancel` |
| --- | --- | --- | --- |
| 1 node | 95,500 | 72,600 | 62,800 |
| 1,024 nodes | 60,700 | 27,400 | 34,600 |
| 16,384 nodes | 4,600 | 1,430 | 3,980 |

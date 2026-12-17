# Topology-aware bidding

**Codename:** `topology`

This experiment corresponds to `Figure 9`. It takes ~2 mins to run a single data point and ~45 mins to run all 20.

## Overview

In this experiment, a training tenant arrives on a cluster of 6 H100 nodes in 3 scale-up domains, where four other tenants hold one node each. We run it with topology-aware bidding off and on, with 10 seeds. With it, the training tenant also bids for the occupied node next to its own; the tenant there moves to a free node. The training tenant runs until its work is done.

Training across scale-up domains runs at a fraction of the full rate, which depends on the network. We use 0.41, measured for ResNet-50 on a 40 Gbps network (Gandiva, OSDI'18, Fig. 2).

## Running Experiments

```bash
# In the repository root
$ ./lc run topology
```

## Processing Output

```bash
$ ./lc plot topology --data topology/out
```

This generates `topology.dat` and `topology.pdf`, the graph in the paper for the median seed.

In our results in `updated/`, the training tenant finishes 1.91x faster on average with topology-aware bidding, and the other tenants meet their goals in both cases.

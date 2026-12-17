# Supplementary results

This directory contains results of additional runs for two experiments. They are not in the paper.

## Figure 9

`topology/topology_seeds.pdf` shows the throughput and completion time of the training tenant for all 10 seeds of [topology](../topology/README.md).

`topology/rdma-off` and `topology/rdma-on` are runs of the same experiment with a scale-out rate of 0.71, measured for VGG19 on a 100 Gbps InfiniBand network (Tiresias, NSDI'19, Fig. 3). `topology/topology_100g.pdf` and `topology/topology_100g_seeds.pdf` are the graphs for these runs.

## Figure 11

`scalability/one` and `scalability/trees` are runs of [scalability](../scalability/README.md) with one object per order book instead of the array (1 repetition), and with the nodes split into 8 trees that run in parallel (`parallel_trees.patch` in the experiment directory, 3 repetitions):

```bash
# In the repository root
$ python3 scalability/run.py run --no-array
$ python3 scalability/run.py run --trees 8 --sizes 8,16,32,64,128,256,512,1024,2048,4096,8192,16384 --reps 3
$ bash scalability/plot_parallel.sh scalability/out/<time> scalability/out/<time>    # several runs, one row each
```

Our results, in requests per second:

| | `buy` | `sell` | `cancel` |
| --- | --- | --- | --- |
| 1 node, no array | 75,100 | 71,800 | 63,400 |
| 1,024 nodes, no array | 837 | 6,070 | 785 |
| 16,384 nodes, no array | 55 | 441 | 24 |
| 1,024 nodes in 8 trees | 116,000 | 70,000 | 63,900 |
| 16,384 nodes in 8 trees | 67,400 | 40,600 | 66,400 |

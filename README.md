# LaissezCloud NSDI'27 Artifact

This repository contains scripts and instructions for running the experiments from our NSDI'27 paper on LaissezCloud.

(Note that we use the non-anonymized project name "LaissezCloud" instead of "Consigliere" as in the original submission.)

## Overview

The artifact comprises two GitHub repositories:

1. [Artifact Scripts and Results](https://github.com/LaissezCloud/lfc-nsdi27-artifact)
2. [Main LaissezCloud Source](https://github.com/LaissezCloud/laissezcloud) (included here as the sub-module `laissezcloud/`)

For both repositories we have created a `nsdi27-ae-submission` tag, and a `nsdi27-ae` branch. The former is the authoritative stable version we submit for evaluation, while we will use the latter branch to push bug-fixes during and after the evaluation period (also in response to AE committee questions if needed). The `main` branches may receive larger (breaking) changes during and after the evaluation period.

### Artifact Script and Result Repository

The Artifact repository contains instructions for running the experiments in the paper along with logs from experiment runs. Each experiment is in a separate directory labeled with the experiment code-name (see overview below). Some experiment directories contain a `paper` directory with execution logs used to produce the graphs and results in the paper (`spot_price` and `llm_autoscaler`). Most experiments include an `updated` folder with results from the version submitted for evaluation. Each experiment also includes a `README.md` with more details on the specific experiment, and plotting scripts for producing the graphs. The directory `supplementary` contains results of additional runs. The directory `evaluation` contains the code that the experiments run besides the system: the FCFS and FCFS-P baselines, the operator agent, the simulated tenants and the deployment files. The [README in evaluation](evaluation/README.md) contains an overview.

### Main LaissezCloud Repository

This repository contains the open source (MIT licensed) code for LaissezCloud: the market, the EconAdapter and the InfraMap. The [README in the main LaissezCloud repository](https://github.com/LaissezCloud/laissezcloud/blob/nsdi27-ae/README.md) contains an overview of the repo.

## Requirements

Running LaissezCloud requires an x86-64 Linux host with a working docker installation with Compose v2, Python 3.9 or newer (3.11 for `llm_autoscaler`), `make`, `bash` and gnuplot with the `pdfcairo` terminal. Other software dependencies are covered by docker images.

We suggest 4 processor cores per concurrently running data point. Running with fewer cores can change results, as tenants and market interact in real time. A data point needs less than 1GB of memory. The docker images require 3-5GB of disk storage, and each data point up to 5MB. Only the optional GPU run of `llm_autoscaler` requires an NVIDIA GPU.

## Getting Started Instructions

Generally, the first step is cloning the repository with its sub-module, and building the docker images. This also downloads the traces, and takes around 5 minutes:

```bash
$ git clone --recurse-submodules -b nsdi27-ae https://github.com/LaissezCloud/lfc-nsdi27-artifact.git
$ cd lfc-nsdi27-artifact
$ ./lc build
```

Next, run two small data points to check the setup. This takes around 5 minutes and ends with `[smoke] PASS`:

```bash
$ ./lc smoke
```

## Detailed Instructions

### LaissezCloud Experiment Orchestration

For our experiments we use the orchestration script `lc` in the root of the repository. It is invoked with the code-name of the experiment to run:

```bash
$ ./lc run subscription_ratio
```

Experiments are specified in the `experiment.json` in each experiment directory, which lists all configurations (see the [harness README](harness/README.md)). `./lc list subscription_ratio` will list the available data points of the experiment.

`./lc run` will run these data points (sequentially by default) and then store the result of each in `out/` in the experiment directory. This enables automated runs of multiple experiments and then analyzing data in a separate step. If a result already exists, then the data point will not be re-run unless `--force` is specified.

The script also supports the `--filter` parameter to specify glob patterns to only run a subset of data points, particularly useful to run individual data points selectively. Multiple instances of the parameter can be specified and will be treated as including any data point that matches any of the filters.

The script also supports running multiple data points in parallel when specifying `--parallel`. To run on multiple machines, `./lc command <experiment>` prints one shell command per data point.

To abort an experiment, use Ctrl+C. If containers are left behind, `./lc clean --yes` removes them.

Finally, `scalability`, `econadapter_loc` and `llm_autoscaler` use their own scripts (see per-experiment details).

### Processing Output

We separate recording raw experiment data from processing and graphing the data. `./lc plot` parses and aggregates the results and generates the graph:

```bash
$ ./lc plot subscription_ratio --data subscription_ratio/out
```

To enable artifact evaluation without re-running every single data point, we also include results from our runs in the artifact repository as mentioned above. Without `--data`, the script processes our results in `updated`. `--data paper` processes the logs in `paper`. Specify `--allow-partial` to process an experiment for which only some data points have been run.

### Experiment Overview

Our artifact comprises the following experiments from the paper. The table below also provides a rough idea for how long running each experiment might take, both for individual data points and for the full experiment run sequentially, as well as the number of processor cores required. Please refer to the individual experiment descriptions linked below for detailed instructions.

| Codename | Section | Figure/Table | Time per point | Total time | Cores required |
| --- | --- | --- | --- | --- | --- |
| [subscription_ratio](subscription_ratio/README.md) | §5.2 | Figure 6 | ~2-4 min | ~4 hours | 4 per data point |
| [price_response](price_response/README.md) | §5.3 | Figure 7 | ~2 min | ~6 min | 4 per data point |
| [cost_efficiency](cost_efficiency/README.md) | §5.3.1 | Figure 8 | ~5 min | ~3 hours | 4 per data point |
| [topology](topology/README.md) | §5.3.2 | Figure 9 | ~2 min | ~45 mins | 4 per data point |
| [power_steering](power_steering/README.md) | §5.4 | Figure 10 | ~11 min | ~2 hours | 4 per data point |
| [scalability](scalability/README.md) | §5.5.1 | Figure 11 | 6-30 s | ~1 hour | an otherwise idle machine |
| [reconfig_cost](reconfig_cost/README.md) | §5.5.2 | Figure 12 | ~2-4 min | ~10 hours | 4 per data point |
| [spot_price](spot_price/README.md) | §5.5.2 | Figure 13 | ~2-4 min | ~3.5 hours | 4 per data point |
| [misconfiguration](misconfiguration/README.md) | §5.5.2, §C | Figure 14 | ~2-4 min | ~6 hours | 4 per data point |
| [volatility](volatility/README.md) | §5.5.2, §C | Figure 15 | ~2-4 min | ~4 hours | 4 per data point |
| [econadapter_loc](econadapter_loc/README.md) | §5.5.3 | Table 2 | | seconds | 1 |
| [llm_autoscaler](llm_autoscaler/README.md) | §7 | N/A | ~13 min | ~40 min | one GPU |

### Artifact Claims

The two repositories should contain all of the software components, configurations, and scripts to run the experiments in the paper. We also include the raw logs of the paper's runs for Figure 13 and for the numbers in §7. We do not include logs of the paper's runs for the other figures, only new results.

Please note that we have made changes to the code and the workloads since submission, including to the tenants and the baselines. The logs in the `paper` directories are from earlier versions of the code. In this artifact the tenants are simulators, also where the paper names the planners of Dynamo and Sailor. As a result, our updated results do not match the paper exactly.

Results are affected by the load of the host, and those of `scalability` by the physical testbed used. Absolute numbers may differ between machines and between runs.

### Errata

For the following figures, our updated results support or improve on these claims of the paper for the figure:

- Figure 8: A budget matches the retention of on-demand at 70% of its spend (0.83 at $2,926, compared to 0.81 at $4,189) and exceeds it at 89% (0.96 at $3,727). Retention saturates with larger budgets.
- Figure 14: Misestimating the overhead is benign in both directions: retention stays at 78-82% from -20% to +20% (80% without an error).
- Figure 15: LaissezCloud outperforms FCFS and FCFS-P at all limits (80-82%, compared to 57% and 65%). The bound on how fast the floor price falls (§5.5.2) is not included in the code.

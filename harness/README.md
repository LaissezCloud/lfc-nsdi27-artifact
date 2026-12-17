# Experiment harness

The harness runs one *unit* (one scheduler arm, one tenant mix, fixed seeds) on one
Docker host and turns container logs into CSV files. `./lc` drives it.

```
scripts/run_evals.py        runs units: compose up, start tenants, wait, parse logs, tear down
scripts/lcimage.py          image identity helpers (imported by run_evals.py)
scripts/lcseed.py           seed derivation shared by the plan generators
scripts/score_retention.py  retention of a run directory
scripts/test_parse_app_logs.py  test of the log parser in run_evals.py
scripts/eval/               plan generator of topology (make_eq12_runplan.py, demand_model.py), wrk settings of
                            scalability (scale_common.py)
experiments/                wrk/Lua drivers of the market scalability test
plots/                      common gnuplot settings
cluster_configs/            supply: node list with types, topology and list prices
experiment_configs/         plan inputs (eq1_2_exp_counts.json, infer_profiles.json, v4b/eq1_2_demand_v2_runplan_lfc.json, ...)
preempt_lists/preempt.lst   priority and preemptible (`victim:`) tenants of the FCFS-P baseline
smoke/                      the ./lc smoke experiment
```

## How a unit runs

`./lc run <exp>` expands `<exp>/experiment.json` into units, skips units that already
have a verified result, and runs the rest, `--parallel N` at a time. For each unit it

1. writes a one-unit run plan ,
2. calls `run_evals.py` with a clean environment: the knobs of `experiment.json`
   plus the image and trace locations. Nothing is inherited from your shell except
   `PATH`, `HOME`, locale and `DOCKER_*` variables,
3. namespaces every Docker object of the unit as `lcae-<8 hex>` (compose project,
   network, containers, per-tenant networks) and publishes no host ports, so
   concurrent units cannot collide,
4. uses the images built by `./lc build` (`compose up --no-build`); it never builds,
5. checks that `stats.csv` has one row per tenant instance, then moves the result to
   `<out>/<arm>/<unit>/` and touches `.verified`. Failed units go to
   `<out>/<arm>/.failed/<unit>.<time>/` and make `./lc run` exit with status 1,
6. removes the unit's containers and networks even after a failure, Ctrl-C, SIGTERM
   (e.g. a scheduler time limit) or SIGHUP (closed ssh session). Only `kill -9` of
   `lc` leaves objects behind: `./lc clean` lists the `lcae-<8 hex>` objects of units
   started from this checkout whose `run_evals.py` process is gone (`.lc-state/units/`),
   `./lc clean --yes` removes them. Units of other checkouts or users, and running
   units, are never touched unless you add `--all` (removes every `lcae-<8 hex>`
   unit object on the host, including running units: do not use it on a shared host).

Before starting, `./lc run` checks the images and the sha256 of every trace
(`traces/fetch.py --verify`). A unit is locked in its `--out` directory while it runs:
a second `lc` process asked to run the same unit into the same directory reports
`[busy]` and does not start it (exit status 1).

Result directory of one unit:

| file | content |
|---|---|
| `unit.json` | every input of the unit (`config`: scheduler, cluster + sha256, seeds, mapping, metadata, all knobs, timeout), image references and IDs, source tree digests, trace sha256, host description, `--parallel`, timing, exit status |
| `stats.csv` | one row per tenant: `app,app_id,start_time,exec_time,work_done,slo_pass,slo_rate,goal_attainment,resource_exchanges,reconfig_duration_ms,total_spend,bankrupt,budget_exhausted_tick,unpaid_node_ticks,requests_total,requests_on_time,goal_attainment_windows`. Inference: `goal_attainment` = `slo_rate` = `requests_on_time / requests_total`, the requests of the run's trace (arrived in ticks 0 to horizon - 30) served in full within 30 ticks; `slo_pass` = all on time; `goal_attainment_windows` = the share of 30-tick windows without a shortfall. The last three columns are empty for other tenants |
| `spend.csv`, `price.csv`, `util.csv`, `per_app/`, `per_app_reconfig/` | timelines parsed from container logs |
| `run_metadata.json`, `run_manifest.json`, `summary.txt`, `baseline_*.csv` | written by run_evals.py |
| `run_evals.stdout.log` | includes the `[demand] K=V` lines run_evals saw (it echoes only some knob names; `unit.json` has all) |
| `logs/<unit>.log`, `logs/setup.log` | every command, the `docker run -e ...` lines of each tenant, all container logs |

`reconfig_duration_ms` is wall-clock time; it differs between any two runs.

## Wall-clock coupling and `--parallel`

The tenants advance in 100 ms ticks of real time and talk to the market, the
EconAgents and cloud-madcim over HTTP with real timers (an EconAgent makes a full pass
every `LFC_EA_TICK` of its tenant's ticks, 1 s = 10 ticks), so host load
can change results, mainly in contended LaissezCloud units. `./lc run` warns when
`--parallel` exceeds one unit per 4 CPUs. Each unit records `--parallel` and the
host in `unit.json`.

## experiment.json (schema 1)

Every experiment directory has one `experiment.json`. Paths are relative to the
repository root, or to the experiment directory when they start with `./`.

```json
{
  "schema": 1,
  "name": "example",
  "description": "free text",
  "cluster": "harness/cluster_configs/cluster.micro_v2.json",
  "experiment_config": "harness/experiment_configs/eq1_2_exp_counts.json",
  "master_seed": 20260314,
  "timeout_seconds": 1500,
  "pre_app_warmup_seconds": 0,
  "plan": { "generator": "harness/scripts/eval/make_eq12_runplan.py",
            "args": ["--cluster", "harness/cluster_configs/cluster.micro_v2.json", "--reps", "5"] },
  "env": { "BATCH_APP_BUDGET": "892", "LFC_EA_TICK": "1s" },
  "arms": [
    {"name": "lfc",  "scheduler": "lfc"},
    {"name": "fcfs-preempt", "scheduler": "fcfs-preempt",
     "preempt_file": "harness/preempt_lists/preempt.lst", "non_preempt_price_factor": 0.35,
     "env": {"MADCIM_FLOOR_RATE": null}, "units": ["exp_*"]}
  ],
  "variants": {
    "name": { "description": "...",
              "unit_env": [ {"units": ["lfc/baseline_*"], "mode": "replace", "env": {}} ] }
  }
}
```

Top-level keys (an arm may override any of `cluster`, `experiment_config`,
`master_seed`, `timeout_seconds`, `pre_app_warmup_seconds`, `plan`):

| key | meaning |
|---|---|
| `schema` | must be `1` |
| `name` | used in run ids and `unit.json` |
| `cluster` | cluster config passed to run_evals (`--cluster-config`) |
| `experiment_config` | run_evals' `--experiment-config`; with a plan it is only echoed into `summary.txt`. Default `harness/experiment_configs/eq1_2_exp_counts.json` |
| `master_seed`, `timeout_seconds`, `pre_app_warmup_seconds` | run_evals flags (defaults 20260316, 1500, 0) |
| `plan` | the units, one of: `{"generator": <script>, "args": [...]}` runs `python3 <script> <out.json> <args...>` from the repository root, the script must write a run plan; `{"file": <run plan json>}`; `{"units": [...]}` inline entries |
| `env` | knobs, `NAME: "string"`. They become the environment of run_evals.py, so they reach the tenants (`run_agents.py` forwards the names it knows as `docker run -e`), compose (exchange: `NON_PREEMPT_PRICE_FACTOR`, `LFC_MAX_BID_INCREASE`; cloud-madcim: `MADCIM_*`) and `LFC_EA_TICK` (the EA `-tick` flag) |
| `arms` | list; the unit id is `<arm name>/<plan entry name>` |
| `variants` | optional named modifications, selected with `--variant` |

A run plan is `{"baseline_runs": [...], "experiment_runs": [...]}`; each entry is
`{"name", "mapping": {app: count}, "seed_bases": {app: int}, "metadata": {...}}`, and
optionally `"env"`: knobs for that unit only, merged over the top-level and arm `env`.
Tenant instance `i` of app `a` gets `LFC_APP_SEED = seed_bases[a] + i - 1`. In an
inline `units` list, set `"kind": "baseline"` for alone-runs (default experiment).
`metadata` is written to `run_metadata.json` with `kind` added.

Arm keys: `name`, `scheduler` (`lfc`, `fcfs`, `fcfs-preempt`), `preempt_file`
(required for `fcfs-preempt`), `non_preempt_price_factor` (default 1.0), `env`
(merged over the top-level `env`; a `null` value removes a knob), `units` (list of
globs over plan entry names; keep only matching entries), and the overrides above.

Variant `unit_env` entries apply in order to units whose id matches one of the
`units` globs: `"mode": "merge"` (default) merges `env`, `"mode": "replace"` replaces
the unit's whole knob set by `env`.

Rules:
- Put every knob in `env`, as a string exactly as it should reach the container.
  Unset knobs fall back to the defaults compiled into the Go code.
- `./lc run <exp> --dry-run` prints the full configuration of every unit.
- The configuration (all of the above, plus the sha256 of the cluster and preempt
  files) is stored in `unit.json`. A verified result whose configuration differs from
  the current `experiment.json` is never silently reused: `./lc run` refuses and asks
  for `--force` or another `--out`.
- To run a generated plan on another seed set, add `"--master-seed", "N"` to the
  `plan.args` of `make_eq12_runplan.py` and use a new `--out` directory.
- `--reps R` repeats each unit R times with identical inputs (`<unit>.r2`, ...). Seed
  replication belongs in the plan (e.g. `--reps 5` of `make_eq12_runplan.py`).
  `--rep K` runs only repetition K (used by `./lc command`).

## Running units on other machines

`./lc command <exp> [--filter GLOB] [--reps R] [--out DIR]` prints one shell line per
unit, e.g.

```
cd "${LC_REPO:-/path/to/artifact}" && ./lc run subscription_ratio --unit 'lfc/exp_...' --out subscription_ratio/out
```

Set `LC_REPO` when the checkout lives at a different path on the remote machine.

#!/usr/bin/env python3
"""Run plan of subscription_ratio (Fig. 6). Called by `lc` (experiment.json "plan").

usage: make_plan.py OUT.json [--reps N] [--master-seed M]

Tenants at ratio 1.0: 6 batch jobs, 2 training jobs, 2 inference services; at 1.5 and 2.0 the same mix x1.5
and x2 on the same cluster. Batch jobs arrive at tick 0. Training jobs arrive at 100 + U[0,50] (odd slots)
or 550 + U[0,50] (even slots); inference services at 100 + U[0,100]; U is drawn from the seed, so every
arm, ratio and alone-run of a seed sees the same arrival of a given tenant slot.
"""
import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "harness" / "scripts"))
from lcseed import stable_seed  # noqa: E402

LABEL = "rightsized-a3"   # seed derivation label (changing it changes every seed)
MIX = {"batch-app": 6, "train-app": 2, "infer-app": 2}
RATIOS = {"1_0": (1, 1.0), "1_5": (2, 1.5), "2_0": (3, 2.0)}   # name -> (group, mix factor = ratio)
PRE = {"batch-app": "BATCH", "infer-app": "INFER", "train-app": "TRAIN"}


def arrival(master, rep, app, slot):
    u = lambda n: stable_seed(master, LABEL, "arrival", rep, app, slot) % (n + 1)
    if app == "batch-app":
        return 0
    if app == "train-app":
        return (100 if slot % 2 else 550) + u(50)
    return 100 + u(100)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--master-seed", type=int, required=True)
    a = ap.parse_args()
    m0 = a.master_seed
    maxslots = {k: int(n * 2) for k, n in MIX.items()}
    exps, bases = [], []
    for rep in range(1, a.reps + 1):
        s = {k: stable_seed(m0, LABEL, rep, k, "slot", 1) for k in ("batch-app", "infer-app", "train-app")}
        env = {f"{PRE[k]}_APP_START_TICK__SLOT{i}": str(arrival(m0, rep, k, i))
               for k, n in maxslots.items() for i in range(1, n + 1)}
        for name, (g, f) in RATIOS.items():
            m = {k: int(round(n * f)) for k, n in MIX.items()}
            ms = "__".join(f"{k}_{n}" for k, n in sorted(m.items()))
            exps.append({"name": f"exp_ratio_{name}_run_{rep:03d}_{ms}", "mapping": m,
                         "seed_bases": {k: s[k] for k in m}, "env": env,
                         "metadata": {"run_kind": "experiment", "mapping": m, "rep_run": rep, "master_seed": m0,
                                      "ratio_group": g, "ratio_value": f}})
        for k, n in maxslots.items():
            for i in range(1, n + 1):
                bases.append({"name": f"baseline_run_{rep:03d}_{k}_slot_{i:02d}", "mapping": {k: 1},
                              "seed_bases": {k: s[k] + i - 1}, "env": env,
                              "metadata": {"run_kind": "baseline", "app": k, "app_slot": i, "rep_run": rep,
                                           "master_seed": m0}})
    Path(a.out).write_text(json.dumps({"baseline_runs": bases, "experiment_runs": exps}, indent=1) + "\n")


if __name__ == "__main__":
    main()

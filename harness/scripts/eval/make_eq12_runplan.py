#!/usr/bin/env python3
"""Run plan of one tenant mix (--mix KEY:B/I/T: batch, inference, training tenants) on a cluster, with an
alone-run for every tenant; used by topology/experiment.json. Without --mix: the three mixes in GROUPS.
The metadata has the nominal ratio (ratio_label) and the one of demand_model.py (ratio_value).

Usage: make_eq12_runplan.py <out.json> [--cluster <cluster.json>] [--reps N] [--master-seed N]
       (--reps defaults to 5 seeds per scheduler arm)
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import demand_model as dm  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]  # harness/
sys.path.insert(0, str(ROOT / "scripts"))
from lcseed import stable_seed  # noqa: E402  (the canonical seed derivation)

SRC = ROOT / "experiment_configs/v4b/eq1_2_demand_v2_runplan_lfc.json"
# Cold-start-aware demands (batch 0.625 / train 0.548 / infer 2.49 H100-eq per
# instance at W=400, infer uncapped; cluster.micro_v2, slack 1.5): integer mixes
# with every app present (`demand_model.py ratio --batch B --infer I --train T`).
GROUPS = [
    ("1_3", "1.3", {"batch-app": 1, "infer-app": 1, "train-app": 1}),
    ("1_5", "1.5", {"batch-app": 1, "infer-app": 1, "train-app": 2}),
    ("2_1", "2.1", {"batch-app": 3, "infer-app": 1, "train-app": 3}),
]
DEFAULT_REPS = 5          # seeds per scheduler arm
EQ_LABEL = "eq1_2"        # seed namespace
BASELINE_SLOTS = 2        # alone-baselines per app per rep (the SRC plan's convention)
APPS = ("batch-app", "infer-app", "train-app")


def counts_of(mapping: dict) -> dict:
    return {"batch": mapping["batch-app"], "infer": mapping["infer-app"], "train": mapping["train-app"]}


def seed_bases_for(rep: int, master_seed: int) -> dict:
    """Seed base per rep and app, derived from the master seed.

    Reps 1-3 reproduce the v4b plan's seeds byte-for-byte (asserted in main).
    """
    return {app: stable_seed(master_seed, EQ_LABEL, rep, app, "slot", 1) for app in APPS}


def baselines_for(rep: int, seeds: dict, master_seed: int, cluster: Path) -> list:
    """Alone-baselines for one rep: every app x slot, seed = base + slot - 1."""
    out = []
    for app in APPS:
        for slot in range(1, BASELINE_SLOTS + 1):
            out.append({
                "name": f"baseline_run_{rep:03d}_{app}_slot_{slot:02d}",
                "mapping": {app: 1},
                "seed_bases": {app: seeds[app] + slot - 1},
                "metadata": {
                    "run_kind": "baseline",
                    "app": app,
                    "app_slot": slot,
                    "cluster_config": str(cluster),
                    "rep_run": rep,
                    "master_seed": master_seed,
                },
            })
    return out


VALUE_OPTS = {"--cluster", "--reps", "--groups", "--mix", "--master-seed"}
FLAG_OPTS = {"--no-baselines"}


def check_args(argv: list[str]) -> None:
    """Stop on an unknown or incomplete argument instead of ignoring it."""
    if len(argv) < 2 or argv[1].startswith("--"):
        sys.exit("usage: make_eq12_runplan.py <out.json> [--cluster F] [--reps N] [--groups G,..] "
                 "[--mix KEY:B/I/T] [--no-baselines] [--master-seed N]")
    i = 2
    while i < len(argv):
        a = argv[i]
        if a in FLAG_OPTS:
            i += 1
        elif a in VALUE_OPTS:
            if i + 1 >= len(argv) or argv[i + 1].startswith("--"):
                sys.exit(f"make_eq12_runplan.py: {a} needs a value")
            i += 2
        else:
            sys.exit(f"make_eq12_runplan.py: unknown argument {a!r}")


def main() -> None:
    check_args(sys.argv)
    out = Path(sys.argv[1]).resolve()
    cluster = (Path(sys.argv[sys.argv.index("--cluster") + 1]) if "--cluster" in sys.argv
               else ROOT / "cluster_configs/cluster.micro_v2.json").resolve()
    reps = int(sys.argv[sys.argv.index("--reps") + 1]) if "--reps" in sys.argv else DEFAULT_REPS
    # --groups 1_5 restricts the plan to some ratio groups, --no-baselines drops
    # the alone-runs. Both exist for sweeps that reuse a FIXED reference
    # denominator (the spot-price sweep normalises every point by the same LFC
    # alone-runs), where regenerating 30 baselines per arm measures nothing. The
    # ratio_group index is taken from the FULL group list either way, so a
    # restricted plan's units stay comparable with a complete campaign's.
    only = (set(sys.argv[sys.argv.index("--groups") + 1].split(","))
            if "--groups" in sys.argv else None)
    # --mix KEY:B/I/T replaces the ratio groups by one mix of B batch, I infer and
    # T train tenants. Without it the plan has the ratio groups.
    groups = GROUPS
    if "--mix" in sys.argv:
        mkey, counts = sys.argv[sys.argv.index("--mix") + 1].split(":")
        b, i, t = (int(x) for x in counts.split("/"))
        mapping = {"batch-app": b, "infer-app": i, "train-app": t}
        groups = [(mkey, f"{dm.ratio(cluster, counts_of(mapping), dict(dm.DEFAULTS), dm.SLACK, verbose=False):.1f}", mapping)]
    no_baselines = "--no-baselines" in sys.argv
    src = json.loads(SRC.read_text())
    exp_by_name = {e["name"]: e for e in src["experiment_runs"]}
    # --master-seed N derives every seed from N instead of the source plan's master
    # seed (the default, which reproduces the paper campaigns' plans exactly).
    seed_override = ("--master-seed" in sys.argv)
    master_seed = (int(sys.argv[sys.argv.index("--master-seed") + 1]) if seed_override
                   else src["plan_metadata"]["master_seed"])
    k = dict(dm.DEFAULTS)
    for n in ("batch_max_nodes", "train_max_nodes", "infer_max_nodes"):
        k[n] = int(k[n])

    true_ratios = {key: round(dm.ratio(cluster, counts_of(m), k, dm.SLACK, verbose=False), 4)
                   for key, _, m in groups}

    # Seeds are derived, not copied, so reps beyond the v4b plan's 3 exist; the
    # first 3 must match it exactly.
    seeds_by_rep = {rep: seed_bases_for(rep, master_seed) for rep in range(1, reps + 1)}
    for rep in range(1, reps + 1):
        ref = exp_by_name.get(f"exp_ratio_2_0_run_{rep:03d}_batch-app_2__infer-app_2__train-app_2")
        if ref and not seed_override and ref["seed_bases"] != seeds_by_rep[rep]:
            raise SystemExit(f"seed drift at rep {rep}: {ref['seed_bases']} != {seeds_by_rep[rep]}")

    experiments = []
    for gi, (key, nominal, mapping) in enumerate(groups, start=1):
        if only is not None and key not in only:
            continue
        mapping_str = "__".join(f"{a}_{n}" for a, n in sorted(mapping.items()))
        for rep in range(1, reps + 1):
            seeds = seeds_by_rep[rep]
            experiments.append({
                "name": f"exp_ratio_{key}_run_{rep:03d}_{mapping_str}",
                "mapping": dict(mapping),
                "seed_bases": {a: seeds[a] for a in mapping},
                "metadata": {
                    "run_kind": "experiment",
                    "mapping": dict(mapping),
                    "ratio_key": key,
                    "ratio_label": nominal,
                    "ratio_group": gi,
                    "ratio_nominal": float(nominal),
                    "ratio_value": true_ratios[key],
                    "rep_run": rep,
                    "master_seed": master_seed,
                    "cluster_config": str(cluster),
                    "demand_model": "demand_model.py v2 (per-app tput, slack 1.5, Lever A: counts @ native rate)",
                },
            })

    baselines = []  # all apps x slots x reps (generated, so reps > 3 have them too)
    if not no_baselines:
        for rep in range(1, reps + 1):
            baselines.extend(baselines_for(rep, seeds_by_rep[rep], master_seed, cluster))
    meta = dict(src["plan_metadata"])
    meta.update({
        "cluster_config": str(cluster),
        "ratios": [nominal for _, nominal, _ in groups],
        "true_ratios": true_ratios,
        "reps": reps,
        "lever": "A (integer counts, INFER_APP_RATE_SCALE=1.0)",
        "demand_model": "demand_model.py v2",
        "note": "node_weights/weighted_* below are legacy; ratio_value in each unit is authoritative",
    })
    if seed_override:
        meta["master_seed"] = master_seed
    plan = {"plan_metadata": meta, "baseline_runs": baselines, "experiment_runs": experiments}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(plan, indent=2) + "\n")
    print(f"wrote {out}: {len(baselines)} baselines + {len(experiments)} experiments "
          f"({reps} reps x {len(experiments)//max(reps,1)} of {len(groups)} groups)")
    for key, nominal, m in groups:
        print(f"  {key}: nominal {nominal}x -> true {true_ratios[key]}x  {m}")
    for rep in range(1, reps + 1):
        src_note = f"master_seed {master_seed}" if seed_override else "= v4b" if f"exp_ratio_2_0_run_{rep:03d}_batch-app_2__infer-app_2__train-app_2" in exp_by_name else "new"
        print(f"  rep {rep} seeds ({src_note}): {seeds_by_rep[rep]}")


if __name__ == "__main__":
    main()

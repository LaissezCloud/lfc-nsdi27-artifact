#!/usr/bin/env python3
"""Summarise cost_efficiency results into cost_efficiency.dat.

usage: summarise.py DATA_DIR [-o OUT.dat] [--allow-partial]

DATA_DIR is the out/ directory of `./lc run cost_efficiency`: one
directory per arm (spot, ondemand, m<k>, fcfs), one unit directory per rep.

Per experiment unit, from the row of inference slot 1 (infer-app, app_id 1) of stats.csv:
  spend      = total_spend
  retention  = min(1, goal_attainment / A), A = goal_attainment of the inference
               tenant's FCFS alone-run with the same seed (fcfs/baseline_run_<rep>_...)
Per point (arm): mean and 95% confidence interval (Student t) over the reps of
spend and retention. The budget label is the unit's INFER_APP_BUDGET__SLOT1 (unit.json).

Also printed (stderr), paired by seed, mean and 95% CI of the difference:
  (a) mean retention of the two largest budgets minus that of the four smallest
  (b) the second-largest budget (m1.539) minus ondemand, with both mean spends
  (c) the budget whose mean spend is closest to spot's, minus spot, with both spends
.dat block 0: one line per point: x x_lo x_hi ret ret_lo ret_hi category label
.dat block 1: one line per unit:  x ret category       (category 1 spot, 3 ondemand, 4 budget)
Completeness: every unit `./lc list cost_efficiency` prints must be present, else the
script stops and lists the missing ones; --allow-partial uses the units that exist.
Python 3 standard library only.
"""
import argparse
import csv
import json
import math
import re
import statistics as st
import sys
from pathlib import Path

T95 = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228, 2.201, 2.179, 2.160, 2.145,
       2.131, 2.120, 2.110, 2.101, 2.093, 2.086, 2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042]


def ci(xs):
    """mean, half-width of the 95% CI (0 for one value)."""
    m = st.mean(xs)
    if len(xs) < 2:
        return m, 0.0
    t = T95[min(len(xs) - 1, len(T95)) - 1]
    return m, t * st.stdev(xs) / math.sqrt(len(xs))


def infer_row(unit: Path):
    rows = list(csv.DictReader((unit / "stats.csv").open(newline="")))
    r = next((x for x in rows if x["app"] == "infer-app" and x["app_id"] == "1"), None)  # slot 1
    if r is None:
        sys.exit(f"{unit}: no infer-app row in stats.csv")
    return r


def rep_of(name: str) -> int:
    return int(re.search(r"run_(\d+)", name).group(1))


# ---- completeness check (same block in every summarise.py of the artifact) ----
# The units a complete result has are the ones `./lc list <exp>` prints. A unit counts as
# present when <data>/<arm>/<unit>/stats.csv has at least one row. Default: stop with the
# list of missing units. --allow-partial: go on and leave out what cannot be computed.


def expected_units(exp_dir: Path) -> list:
    import subprocess
    lc = exp_dir.parent / "lc"
    r = subprocess.run([sys.executable, str(lc), "list", str(exp_dir)], capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"summarise.py: `lc list {exp_dir.name}` failed:\n{r.stdout}{r.stderr}")
    return [l.strip() for l in r.stdout.splitlines() if l.strip()]


def unit_present(data: Path, uid: str) -> bool:
    s = data / uid / "stats.csv"
    return s.is_file() and len(s.read_text().strip().splitlines()) >= 2


def check_complete(data: Path, exp_dir: Path, allow_partial: bool) -> set:
    expected = expected_units(exp_dir)
    missing = [u for u in expected if not unit_present(data, u)]
    print(f"[check] {len(expected) - len(missing)} of {len(expected)} expected units present "
          f"(`lc list {exp_dir.name}`)", file=sys.stderr)
    if missing:
        for u in missing:
            print(f"[check] missing: {u}", file=sys.stderr)
        if not allow_partial:
            sys.exit(f"summarise.py: {len(missing)} expected unit(s) missing (listed above). Run them, "
                     "or pass --allow-partial to plot only the points that can be computed.")
    return set(missing)
# ---- end of completeness check ----


def paired(name, a: dict, b: dict):
    reps = sorted(set(a) & set(b))
    if not reps:
        return f"{name}: no common seeds"
    m, h = ci([a[r] - b[r] for r in reps])
    return f"{name}: {m:+.3f} [{m - h:+.3f}, {m + h:+.3f}] (n={len(reps)} seeds)"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("data", type=Path)
    ap.add_argument("-o", "--out", type=Path, default=None)
    ap.add_argument("--allow-partial", action="store_true", help="use the units that exist")
    a = ap.parse_args()
    check_complete(a.data, Path(__file__).resolve().parent, a.allow_partial)

    alone = {}
    for u in sorted((a.data / "fcfs").glob("baseline_*")):
        if unit_present(a.data, f"fcfs/{u.name}"):
            alone[rep_of(u.name)] = float(infer_row(u)["goal_attainment"])
    if not alone:
        sys.exit("summarise.py: no FCFS alone-run (fcfs/baseline_*): it is the denominator of every point")

    arms = {}  # name -> dict(cat, mult, label, spend{rep}, ret{rep})
    for arm in sorted(p for p in a.data.iterdir() if p.is_dir() and not p.name.startswith((".", "_"))):
        m = re.fullmatch(r"m(\d+\.\d+)", arm.name)
        cat = {"spot": 1, "ondemand": 3}.get(arm.name) or (4 if m else None)
        if cat is None:
            if arm.name != "fcfs":
                print(f"note: {arm.name} is not an arm of this experiment; ignored", file=sys.stderr)
            continue
        d = {"cat": cat, "mult": float(m.group(1)) if m else -1.0,
             "label": "", "spend": {}, "ret": {}}
        for u in sorted(arm.glob("exp_*")):
            if not unit_present(a.data, f"{arm.name}/{u.name}") or ".r" in u.name:
                continue
            rep = rep_of(u.name)
            if rep not in alone or alone[rep] <= 0:
                print(f"WARN: {arm.name}/{u.name}: no usable alone-run for rep {rep}; left out", file=sys.stderr)
                continue
            r = infer_row(u)
            d["spend"][rep] = float(r["total_spend"])
            d["ret"][rep] = min(1.0, float(r["goal_attainment"]) / alone[rep])
            if not d["label"] and (u / "unit.json").is_file():
                env = json.loads((u / "unit.json").read_text()).get("config", {}).get("env", {})
                d["label"] = env.get("INFER_APP_BUDGET__SLOT1", "") if cat == 4 else ""
        if d["spend"]:
            arms[arm.name] = d
    if not arms:
        sys.exit("summarise.py: no experiment unit with stats.csv found")

    order = sorted(arms, key=lambda n: (arms[n]["cat"], arms[n]["mult"]))
    out = ["# block 0: one line per point   cols: x x_lo x_hi retention ret_lo ret_hi category label",
           "#   x = mean infer spend, retention = mean min(1, goal / FCFS alone goal of the same seed); lo/hi = 95% CI"]
    print(f"{'arm':>9} {'budget':>6} {'n':>2} {'spend (95% CI)':>22} {'retention (95% CI)':>24}", file=sys.stderr)
    for n in order:
        d = arms[n]
        xm, xh = ci(list(d["spend"].values()))
        rm, rh = ci(list(d["ret"].values()))
        out.append(f"{xm:.2f} {max(0, xm - xh):.2f} {xm + xh:.2f} {rm:.4f} {max(0, rm - rh):.4f} {min(1, rm + rh):.4f} "
                   f"{d['cat']} {d['label'] or '-'}")
        print(f"{n:>9} {d['label'] or '-':>6} {len(d['spend']):>2} {xm:>9.0f} [{xm - xh:>5.0f},{xm + xh:>5.0f}] "
              f"{rm:>9.3f} [{rm - rh:>6.3f},{rm + rh:>6.3f}]", file=sys.stderr)
    out += ["", "", "# block 1: one line per unit   cols: x retention category"]
    for n in order:
        for rep in sorted(arms[n]["spend"]):
            out.append(f"{arms[n]['spend'][rep]:.2f} {arms[n]['ret'][rep]:.4f} {arms[n]['cat']}")
    text = "\n".join(out) + "\n"
    if a.out:
        a.out.write_text(text)
    else:
        sys.stdout.write(text)

    budgets = [n for n in order if arms[n]["cat"] == 4]
    def mean_by_seed(names):
        reps = set.intersection(*(set(arms[n]["ret"]) for n in names)) if names else set()
        return {r: st.mean(arms[n]["ret"][r] for n in names) for r in reps}
    print("comparisons (paired by seed, mean [95% CI]):", file=sys.stderr)
    if len(budgets) >= 6:
        print("  (a) " + paired("two largest budgets minus four smallest", mean_by_seed(budgets[-2:]),
                                mean_by_seed(budgets[:4])), file=sys.stderr)
    if len(budgets) >= 2 and "ondemand" in arms:
        b2 = budgets[-2]  # m1.539: the second-largest budget
        print("  (b) " + paired(f"{b2} minus ondemand", arms[b2]["ret"], arms["ondemand"]["ret"])
              + f"; spend {st.mean(arms[b2]['spend'].values()):.0f} vs {st.mean(arms['ondemand']['spend'].values()):.0f}",
              file=sys.stderr)
    if "spot" in arms and budgets:
        sx = st.mean(arms["spot"]["spend"].values())
        near = min(budgets, key=lambda n: abs(st.mean(arms[n]["spend"].values()) - sx))
        print(f"  (c) " + paired(f"{near} (closest mean spend) minus spot", arms[near]["ret"], arms["spot"]["ret"])
              + f"; spend {st.mean(arms[near]['spend'].values()):.0f} vs {sx:.0f}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

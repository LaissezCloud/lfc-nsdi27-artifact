#!/usr/bin/env python3
"""Summarise spot_price results into spot_price.dat.

usage: summarise.py DATA_DIR [-o OUT.dat] [--allow-partial | --fill-alone]

DATA_DIR holds one directory per arm, each with one directory per unit
(stats.csv): either paper/ or an out/ directory of `./lc run spot_price`.
Arm names: `fcfs` (list price, the reference line), `lfc-sXYZ` and
`fcfs-preempt-sXYZ` with spot price S = XYZ/100 of on-demand list.

Metric (the same definition in every experiment of the artifact):
  alone value  = goal_attainment of the alone-run with the same (rep, app, slot) in the fcfs
                 arm: one denominator per seed and tenant, shared by all arms (a tenant slot
                 without a planned alone-run: mean of that app's fcfs alone-runs of the rep)
  run value    = unweighted mean over the run's tenant rows of min(1, goal_attainment / alone value)
  revenue      = sum of total_spend over the run's tenant rows
With --fill-alone (used for paper/): alone value = mean slo_rate of the app over all
alone-runs of the same arm.
Only the contended runs exp_ratio_1_5_* are summarised.
Block 0: one row per run; block 1: per-cell mean/min/max (what the figure plots).
Completeness: every unit `./lc list spot_price` prints must be present, else the script
stops and lists the missing ones; so does an fcfs alone-run with goal_attainment 0.
--allow-partial plots what exists: a shared run without its fcfs alone-runs is left out,
missing shared runs just lower n.
--fill-alone (plot.sh sets it for paper/) takes the mean over the alone-runs that exist; it prints every denominator that rests on fewer
alone-runs than planned.
Python 3 standard library only.
"""
import argparse
import csv
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

APPS = ("batch-app", "infer-app", "train-app")
NAMES = {1: "LaissezCloud", 2: "FCFS", 3: "FCFS-P"}


def arm_key(name: str):
    if name == "fcfs":
        return -1.0, 2
    m = re.fullmatch(r"(lfc|fcfs-preempt)-s(\d+)", name)
    if not m:
        return None
    return int(m.group(2)) / 100.0, 1 if m.group(1) == "lfc" else 3


def rows_of(unit: Path):
    s = unit / "stats.csv"
    if not (s.is_file() and s.stat().st_size):
        return []
    return list(csv.DictReader(s.open(newline="")))


def unit_dirs(arm_dir: Path, glob: str):
    for u in sorted(arm_dir.glob(glob)):
        if not u.is_dir():
            continue
        if ".r" in u.name:
            print(f"note: ignoring repetition {arm_dir.name}/{u.name}", file=sys.stderr)
            continue
        yield u


def rep_of(u: Path) -> int:
    return int(re.search(r"_run_(\d+)_", u.name).group(1))


def fcfs_alone(arm_dir: Path) -> dict:
    """(rep, app, slot) -> goal_attainment of the fcfs alone-run."""
    m = {}
    for u in unit_dirs(arm_dir, "baseline_run_*"):
        slot = int(re.search(r"_slot_(\d+)$", u.name).group(1))
        for r in rows_of(u):
            m[(rep_of(u), r["app"], slot)] = float(r["goal_attainment"])
    return m


def shared_value(rows, rep, amap):
    """-> (run value, None) or (None, reason)."""
    vals = []
    for r in rows:
        key = (rep, r["app"], int(r["app_id"]))
        base = amap.get(key)
        if base is None:
            same = [v for (rp, ap, _), v in amap.items() if rp == rep and ap == r["app"]]
            if not same:
                return None, f"no fcfs alone-run of {r['app']} in rep {rep}"
            base = statistics.mean(same)
        if base <= 0.0:
            return None, f"fcfs alone value of {r['app']} slot {key[2]} rep {rep} is 0"
        vals.append(min(1.0, float(r["goal_attainment"]) / base))
    return (statistics.mean(vals), None) if vals else (None, "no rows")


def alone_means(arm_dir: Path, field: str = "slo_rate"):
    per_app = defaultdict(list)
    for u in unit_dirs(arm_dir, "baseline_run_*"):
        for app in APPS:
            if f"_{app}_slot_" in u.name:
                per_app[app] += [float(r[field]) for r in rows_of(u) if r["app"] == app]
    return {a: statistics.mean(v) for a, v in per_app.items() if v}, \
        {a: len(v) for a, v in per_app.items()}


# ---- completeness check (same block in every summarise.py of the artifact) ----
# The units a complete result has are the ones `./lc list <exp>` prints. A unit counts as
# present when <data>/<arm>/<unit>/stats.csv has at least one row. Default: stop with the
# list of missing units. --allow-partial: go on and leave out what cannot be computed.
# --fill-alone: reports, never stops.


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


def check_complete(data: Path, exp_dir: Path, allow_partial: bool, fill_alone: bool) -> set:
    """Return the set of expected unit ids that are missing (after reporting them)."""
    expected = expected_units(exp_dir)
    missing = [u for u in expected if not unit_present(data, u)]
    print(f"[check] {len(expected) - len(missing)} of {len(expected)} expected units present "
          f"(`lc list {exp_dir.name}`)", file=sys.stderr)
    if missing:
        for u in missing:
            arm, name = u.split("/", 1)
            failed = sorted((data / arm / ".failed").glob(name + ".*")) if (data / arm / ".failed").is_dir() else []
            print(f"[check] missing: {u}" + (f"   (failed attempt: {arm}/.failed/{failed[-1].name})" if failed else ""),
                  file=sys.stderr)
        if not (allow_partial or fill_alone):
            sys.exit(f"summarise.py: {len(missing)} expected unit(s) missing (listed above). Run them, "
                     "or pass --allow-partial to plot only the points that can be computed.")
    return set(missing)
# ---- end of completeness check ----


def frozen_metric(a, missing_units) -> int:
    gone = sorted(u for u in missing_units if u.startswith("fcfs/baseline_"))
    if gone:
        print(f"[partial] {len(gone)} fcfs alone-run(s) missing; shared runs that need them are left out",
              file=sys.stderr)
    amap = fcfs_alone(a.data / "fcfs")
    zero = sorted(k for k, v in amap.items() if v <= 0.0)
    for k in zero:
        print(f"[check] fcfs alone-run rep {k[0]} {k[1]} slot {k[2]} has goal_attainment 0", file=sys.stderr)
    if zero and not a.allow_partial:
        sys.exit("summarise.py: an fcfs alone-run with goal_attainment 0 cannot normalise (listed above); "
                 "pass --allow-partial to leave out the shared runs that need it")
    cells, own, left_out = {}, {}, []
    for arm_dir in sorted(p for p in a.data.iterdir() if p.is_dir() and not p.name.startswith(".")):
        key = arm_key(arm_dir.name)
        if key is None:
            print(f"note: {arm_dir.name} is not an arm of this experiment; ignored", file=sys.stderr)
            continue
        own_denom, _ = alone_means(arm_dir, "goal_attainment")
        out, own_vals = [], []
        for u in unit_dirs(arm_dir, "exp_ratio_1_5_run_*"):
            rows = rows_of(u)
            if not rows:
                continue
            v, why = shared_value(rows, rep_of(u), amap)
            if why:
                left_out.append(f"{arm_dir.name}/{u.name}: {why}")
                continue
            out.append((v, sum(float(r.get("total_spend") or 0.0) for r in rows)))
            o = [min(1.0, float(r["goal_attainment"]) / own_denom[r["app"]]) for r in rows if own_denom.get(r["app"])]
            if len(o) == len(rows):
                own_vals.append(statistics.mean(o))
        cells[key], own[key] = out, own_vals
    for x in left_out:
        print(f"[check] {x}", file=sys.stderr)
    if left_out and not a.allow_partial:
        sys.exit(f"summarise.py: {len(left_out)} shared run(s) cannot be normalised (reasons above); "
                 "pass --allow-partial to leave them out")
    if not any(cells.values()):
        sys.exit("summarise.py: no shared run (exp_ratio_1_5_*) with usable fcfs alone-runs found")
    lines = ["# block 0: spot-price sensitivity, contended runs (exp_ratio_1_5_*)",
             "# block spot series retention revenue",
             "# series 1 LaissezCloud (lfc), 2 FCFS (list price; spot = -1 sentinel), 3 FCFS-P",
             "# spot = spot price / on-demand list: LaissezCloud operator floor MADCIM_FLOOR_RATE = S x 1.43,",
             "#        FCFS-P non-preempt price factor = S (S=0.35 is the default; that arm sets no floor knob)",
             f"# retention = goal_attainment / the same tenant's fcfs alone-run ({len(amap)} fcfs alone-runs)",
             "# one row per run."]
    for (spot, series) in sorted(cells):
        for ret, rev in cells[(spot, series)]:
            lines.append(f"0 {spot:g} {series} {ret:.6f} {rev:.3f}")
    lines += ["", "# block 1: per-cell summary (what the figure plots)",
              "# block spot series ret_mean ret_min ret_max rev_mean rev_min rev_max n"]
    for (spot, series) in sorted(cells):
        vals = cells[(spot, series)]
        if not vals:
            continue
        r = [v[0] for v in vals]
        v = [x[1] for x in vals]
        lines.append(f"1 {spot:g} {series} {statistics.mean(r):.6f} {min(r):.6f} {max(r):.6f} "
                     f"{statistics.mean(v):.3f} {min(v):.3f} {max(v):.3f} {len(vals)}")
    text = "\n".join(lines) + "\n"
    if a.out:
        a.out.write_text(text)
    else:
        sys.stdout.write(text)
    print(f"{'spot':>6} {'series':>13} {'n':>2} {'retention':>9} {'revenue':>9}", file=sys.stderr)
    for (spot, series) in sorted(cells):
        vals = cells[(spot, series)]
        if vals:
            tag = "list" if spot < 0 else f"{spot:g}"
            o = own[(spot, series)]
            print(f"{tag:>6} {NAMES[series]:>13} {len(vals):>2} {statistics.mean(x[0] for x in vals):>9.4f} "
                  f"{statistics.mean(x[1] for x in vals):>9.1f}",
                  file=sys.stderr)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("data", type=Path)
    ap.add_argument("-o", "--out", type=Path, default=None, help="output .dat (default: stdout)")
    ap.add_argument("--allow-partial", action="store_true",
                    help="plot what exists; leave out arms whose alone-runs are incomplete")
    ap.add_argument("--fill-alone", action="store_true",
                    help="mean over the alone-runs that exist")
    a = ap.parse_args()
    if a.allow_partial and a.fill_alone:
        sys.exit("summarise.py: --allow-partial and --fill-alone exclude each other")
    # `lc list` does not apply to paper/
    missing_units = set() if a.fill_alone else check_complete(a.data, Path(__file__).resolve().parent, a.allow_partial, False)

    if not a.fill_alone:
        return frozen_metric(a, missing_units)
    cells, denoms = {}, {}
    for arm_dir in sorted(p for p in a.data.iterdir() if p.is_dir() and not p.name.startswith(".")):
        key = arm_key(arm_dir.name)
        if key is None:
            print(f"note: {arm_dir.name} is not an arm of this experiment; ignored", file=sys.stderr)
            continue
        gone = sorted(u for u in missing_units if u.startswith(arm_dir.name + "/baseline_"))
        if gone and not a.fill_alone:
            print(f"[partial] left out arm {arm_dir.name}: {len(gone)} alone-run(s) missing", file=sys.stderr)
            continue
        if gone:
            print(f"[fill-alone] {arm_dir.name}: denominators from the alone-runs that exist; "
                  f"{len(gone)} planned alone-run(s) absent: {', '.join(g.split('/', 1)[1] for g in gone)}",
                  file=sys.stderr)
        for u in unit_dirs(arm_dir, "baseline_run_*"):
            for r in rows_of(u):
                if float(r["slo_rate"]) <= 0.0:
                    print(f"[check] alone-run {arm_dir.name}/{u.name} has slo_rate 0 (enters the mean as 0)",
                          file=sys.stderr)
        denom, counts = alone_means(arm_dir)
        missing = [x for x in APPS if x not in denom]
        if missing:
            print(f"WARN: {arm_dir.name}: no alone-runs for {missing}; their rows are skipped", file=sys.stderr)
        denoms[key] = (denom, counts)
        out = []
        for u in unit_dirs(arm_dir, "exp_ratio_1_5_run_*"):
            rows = rows_of(u)
            if not rows:
                print(f"WARN: no stats.csv in {arm_dir.name}/{u.name}; skipped", file=sys.stderr)
                continue
            rets = [min(1.0, float(r["slo_rate"]) / denom[r["app"]]) for r in rows if denom.get(r["app"])]
            rev = sum(float(r.get("total_spend") or 0.0) for r in rows)
            if rets:
                out.append((statistics.mean(rets), rev))
        cells[key] = out

    if not any(cells.values()):
        sys.exit("summarise.py: no shared run (exp_ratio_1_5_*) with usable alone-runs found")
    lines = ["# block 0: spot-price sensitivity, contended runs (exp_ratio_1_5_*)",
             "# block spot series retention revenue",
             "# series 1 LaissezCloud (lfc), 2 FCFS (list price; spot = -1 sentinel), 3 FCFS-P",
             "# spot = spot price / on-demand list: LaissezCloud operator floor MADCIM_FLOOR_RATE = S x 1.43,",
             "#        FCFS-P non-preempt price factor = S (S=0.35 is the default; that arm sets no floor knob)",
             "# retention normalised by each arm's own alone-runs (mean slo_rate per app); denominators (n runs):"]
    for (spot, series), (d, n) in sorted(denoms.items()):
        tag = "list" if spot < 0 else f"{spot:g}x"
        lines.append(f"#   spot {tag:>5} series {series}: "
                     + ", ".join(f"{x} {d[x]:.4f} ({n.get(x, 0)})" for x in APPS if x in d))
    lines.append("# one row per run.")
    for (spot, series) in sorted(cells):
        for ret, rev in cells[(spot, series)]:
            lines.append(f"0 {spot:g} {series} {ret:.6f} {rev:.3f}")
    lines += ["", "# block 1: per-cell summary (what the figure plots)",
              "# block spot series ret_mean ret_min ret_max rev_mean rev_min rev_max n"]
    for (spot, series) in sorted(cells):
        vals = cells[(spot, series)]
        if not vals:
            continue
        r = [v[0] for v in vals]
        v = [x[1] for x in vals]
        lines.append(f"1 {spot:g} {series} {statistics.mean(r):.6f} {min(r):.6f} {max(r):.6f} "
                     f"{statistics.mean(v):.3f} {min(v):.3f} {max(v):.3f} {len(vals)}")
    text = "\n".join(lines) + "\n"
    if a.out:
        a.out.write_text(text)
    else:
        sys.stdout.write(text)

    print(f"{'spot':>6} {'series':>13} {'n':>2} {'retention':>9} {'revenue':>9}", file=sys.stderr)
    for (spot, series) in sorted(cells):
        vals = cells[(spot, series)]
        if vals:
            tag = "list" if spot < 0 else f"{spot:g}"
            print(f"{tag:>6} {NAMES[series]:>13} {len(vals):>2} {statistics.mean(x[0] for x in vals):>9.4f} "
                  f"{statistics.mean(x[1] for x in vals):>9.1f}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

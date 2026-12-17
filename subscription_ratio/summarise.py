#!/usr/bin/env python3
"""Summarise subscription_ratio results into subscription_ratio.dat.

usage: summarise.py DATA_DIR [-o OUT.dat] [--allow-partial]

DATA_DIR holds one directory per arm (lfc, fcfs, fcfs-preempt, fcfs-spot), each with one
directory per unit containing stats.csv and run_metadata.json: updated/
or an out/ directory of `./lc run subscription_ratio`.

Metric (the same definition in every experiment of the artifact):
  alone value  = goal_attainment of the alone-run with the same (rep, app, slot) in the
                 FCFS arm: one denominator per seed and tenant, shared by all arms
                 (details: "alone-run lookup" below)
  row value    = min(1, goal_attainment / alone value)
  run value    = mean over the run's tenant rows (unweighted)
Block 0 has one row per contended run, sorted by (group, series, value).
Block 1 has per-cell means, plus the mean run spend (sum of total_spend).
Completeness: every unit `./lc list subscription_ratio` prints must be present, else
the script stops and lists the missing ones; an alone-run with slo_rate 0 also stops it.
--allow-partial leaves out the shared runs that cannot be normalised and prints them.
Python 3 standard library only.
"""
import argparse
import csv
import json
import statistics
import sys
from pathlib import Path

SERIES = {"lfc": 1, "fcfs": 2, "fcfs-preempt": 3, "fcfs-spot": 4}
NAMES = {1: "LaissezCloud", 2: "FCFS", 3: "FCFS-P", 4: "FCFS-spot"}


def units(arm_dir: Path, prefix: str):
    for u in sorted(p for p in arm_dir.iterdir() if p.is_dir() and p.name.startswith(prefix)):
        if ".r" in u.name:  # extra identical-input repetitions from `lc run --reps`
            print(f"note: ignoring repetition {arm_dir.name}/{u.name}", file=sys.stderr)
            continue
        if not (u / "stats.csv").is_file():
            print(f"WARN: {arm_dir.name}/{u.name} has no stats.csv; skipped", file=sys.stderr)
            continue
        yield u, json.loads((u / "run_metadata.json").read_text()), \
            list(csv.DictReader((u / "stats.csv").open(newline="")))


def alone_map(arm_dir: Path, field: str) -> dict:
    m = {}
    for u, md, rows in units(arm_dir, "baseline_"):
        if len(rows) != 1:
            sys.exit(f"{u}: expected one stats row in an alone-run, found {len(rows)}")
        m[(int(md["rep_run"]), str(md["app"]), int(md["app_slot"]))] = float(rows[0][field])
    return m


# ---- completeness check ----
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
        if not allow_partial:
            sys.exit(f"summarise.py: {len(missing)} expected unit(s) missing (listed above). Run them, "
                     "or pass --allow-partial to plot only the points that can be computed.")
    return set(missing)
# ---- end of completeness check ----


# ---- alone-run lookup ----
# Normal rule: the alone-run with the same (rep, app, slot) in the denominator arm.
#   - missing although `lc list` expects it -> problem (stop, or leave the run out)
#   - present with slo_rate 0               -> problem, reported by name (never replaced)
#   - no such alone-run in the plan (a 3rd instance of an app when the plan has 2 alone
#     slots per app)                         -> mean of that app's alone-runs of the same rep,
#     counted and printed; a problem if one of those is 0 or there is none


def _slo(v):
    return v[0] if isinstance(v, tuple) else v


def _mean(vals):
    if isinstance(vals[0], tuple):
        return tuple(sum(x[i] for x in vals) / len(vals) for i in range(len(vals[0])))
    return sum(vals) / len(vals)


def resolve_alone(m, rep, app, slot, arm, expected, log):
    """-> (alone value, None) or (None, problem text)."""
    exact = m.get((rep, app, slot))
    name = f"{arm}/baseline_run_{rep:03d}_{app}_slot_{slot:02d}"
    if exact is not None and _slo(exact) > 0.0:
        return exact, None
    if exact is not None:
        return None, f"alone-run {name} has slo_rate 0"
    if name in expected:
        return None, f"alone-run {name} is missing"
    same_rep = [v for (r, a, _), v in m.items() if r == rep and a == app]
    if not same_rep or any(_slo(v) <= 0.0 for v in same_rep):
        return None, f"{app} slot {slot} has no alone-run in the plan, and the alone-runs of {app} in rep {rep} of {arm} are missing or 0"
    log.setdefault("unplanned", set()).add(f"{arm}: {app} slot {slot}, rep {rep} ({len(same_rep)} alone-runs)")
    return _mean(same_rep), None


def report_alone_log(log):
    for x in sorted(log.get("unplanned", ())):
        print(f"[note] no alone-run planned for {x}; used the mean of that app's alone-runs of the same rep",
              file=sys.stderr)
# ---- end of alone-run lookup ----


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("data", type=Path)
    ap.add_argument("-o", "--out", type=Path, default=None, help="output .dat (default: stdout)")
    ap.add_argument("--allow-partial", action="store_true",
                    help="plot what exists; leave out runs that cannot be normalised")
    a = ap.parse_args()
    exp_dir = Path(__file__).resolve().parent
    missing = check_complete(a.data, exp_dir, a.allow_partial)
    expected = set(expected_units(exp_dir))
    log, problems, left_out = {}, [], []

    field = "goal_attainment"
    runs = []  # (group, series, value, spend, ratio_value)
    per_arm = {}  # (group, series) -> per-arm values (own alone-runs), printed only
    for arm, series in SERIES.items():
        d = a.data / arm
        if not d.is_dir():
            print(f"WARN: no arm directory {d}; series {NAMES[series]} missing", file=sys.stderr)
            continue
        denom = "fcfs"
        m = alone_map(a.data / denom, field) if (a.data / denom).is_dir() else {}
        own = alone_map(d, field)
        for u, md, rows in units(d, "exp_"):
            rep = int(md["rep_run"])
            vals, bad, own_vals = [], [], []
            for r in rows:
                ob = own.get((rep, r["app"], int(r["app_id"])))
                own_vals.append(min(1.0, float(r[field]) / ob) if ob else None)
                base, why = resolve_alone(m, rep, r["app"], int(r["app_id"]), denom, expected, log)
                if why:
                    bad.append(why)
                    continue
                vals.append(min(1.0, float(r[field]) / base))
            if bad:
                problems += [f"{arm}/{u.name}: {w}" for w in bad]
                left_out.append(f"{arm}/{u.name}")
                continue
            if not vals:
                print(f"WARN: {arm}/{u.name}: no usable rows; run skipped", file=sys.stderr)
                continue
            spend = sum(float(r.get("total_spend") or 0.0) for r in rows)
            runs.append((int(md["ratio_group"]), series, sum(vals) / len(vals), spend,
                         float(md.get("ratio_value", 0.0))))
            if own_vals and None not in own_vals:
                per_arm.setdefault((int(md["ratio_group"]), series), []).append(sum(own_vals) / len(own_vals))

    report_alone_log(log)
    if problems:
        for x in sorted(set(problems)):
            print(f"[check] {x}", file=sys.stderr)
        if not a.allow_partial:
            sys.exit(f"summarise.py: {len(left_out)} shared run(s) cannot be normalised (reasons above); "
                     "pass --allow-partial to leave them out")
        print(f"[partial] left out {len(left_out)} shared run(s): {', '.join(left_out)}", file=sys.stderr)
    if not runs:
        sys.exit("summarise.py: no shared run could be normalised; a run needs the alone-runs "
                 "(baseline_*) of the same seed in the fcfs arm")
    lines = ["# block group series value"]
    for g, s, v, _, _ in sorted(runs, key=lambda x: (x[0], x[1], x[2])):
        lines.append(f"0 {g} {s} {v:.6f}")
    lines += ["", "",
              "# block 1: per-cell summary (not plotted)",
              "# series 1 LaissezCloud (lfc), 2 FCFS, 3 FCFS-P, 4 FCFS-spot; ratio = need/supply of the run (run_metadata ratio_value)",
              "# spend = mean over runs of the run's summed tenant total_spend ($)",
              "# block group series ratio mean min max spend n"]
    cells = {}
    for g, s, v, sp, rv in runs:
        cells.setdefault((g, s), []).append((v, sp, rv))
    for (g, s), xs in sorted(cells.items()):
        v = [x[0] for x in xs]
        lines.append(f"1 {g} {s} {xs[0][2]:.4f} {statistics.mean(v):.4f} {min(v):.4f} {max(v):.4f} "
                     f"{statistics.mean(x[1] for x in xs):.2f} {len(xs)}")
    text = "\n".join(lines) + "\n"
    if a.out:
        a.out.write_text(text)
    else:
        sys.stdout.write(text)

    print(f"{'ratio':>6} {'series':>13} {'n':>2} {'mean':>7} {'spend':>9}", file=sys.stderr)
    for (g, s), xs in sorted(cells.items()):
        pa = per_arm.get((g, s))
        print(f"{xs[0][2]:>6.3f} {NAMES[s]:>13} {len(xs):>2} {statistics.mean(x[0] for x in xs):>7.4f} "
              f"{statistics.mean(x[1] for x in xs):>9.2f}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

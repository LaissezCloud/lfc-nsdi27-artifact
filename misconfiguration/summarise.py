#!/usr/bin/env python3
"""Summarise a sensitivity sweep (reconfig_cost, volatility, misconfiguration) into a .dat file.

usage: summarise.py EXPERIMENT DATA_DIR [-o OUT.dat] [--vars OUT.vars] [--allow-partial]

EXPERIMENT is reconfig_cost, volatility or misconfiguration. DATA_DIR holds one
directory per arm (as written by `./lc run <exp> --out DATA_DIR`), each with one
directory per unit containing stats.csv, run_metadata.json, per_app/ and
per_app_reconfig/. The same file is shipped in the three experiment directories.

Retention (the same definition in every experiment of the artifact):
  alone value = goal_attainment of the alone-run with the same (rep, app, slot) in the
                FCFS denominator arm, one denominator shared by every arm of the point
                ("alone-run lookup" below)
  perf        = min(1, goal_attainment / alone value)       per tenant row
Loss split (stacked plots; computed from the runs, never from constants):
  w           = node-time spent reconfiguring / node-time held, from the tenant's
                per_app_reconfig/ and per_app/ spans (wall-clock ms)
  reconfig    = min(1 - perf, max(0, w_run - w_alone))      extra reconfiguration
                share over the same alone-run as the denominator
  other       = 1 - perf - reconfig                         everything else (waiting,
                placement, being outbid)
  perf + reconfig + other = 1 for every tenant, so every stacked bar sums to 1.
Run value = mean over the run's tenant rows; point value = mean over runs (seeds).

Denominator arm (which alone-runs normalise a point):
  reconfig_cost     <sched>-s<x> -> fcfs-s<x>: the multiplier changes the tenant itself,
                    also when it runs alone, so the denominator is at the same s
  volatility        every arm -> fcfs
  misconfiguration  every arm -> fcfs (alone-runs only)

Output: block 0 = one row per contended run: series x rep perf reconfig other
        block 1 = one row per point: series x n mean median min max perf reconfig other
series 1 = LaissezCloud sweep, 2 = FCFS, 3 = FCFS-P, 4 = LaissezCloud default (no clip).
--vars writes shell assignments (XS, reference means) for plot.sh.
Completeness: every unit `./lc list EXPERIMENT` prints must be present, else the script
stops and lists the missing ones; an alone-run with goal_attainment 0 also stops it (by name).
--allow-partial plots what exists, leaves out the contended runs that cannot be normalised
and prints them. Nothing is ever filled in for a missing or zero alone-run.
The number of runs behind each point is printed and written to block 1 (column n).
Python 3 standard library only.
"""
import argparse
import csv
import json
import re
import statistics
import sys
from pathlib import Path

SCHED_SERIES = {"lfc": 1, "fcfs": 2, "fcfs-preempt": 3}


FIELD = "goal_attainment"


def parse_arm(exp: str, arm: str):
    """-> (series, x, denominator arm, per-arm denominator arm) or None to ignore the directory."""
    if exp == "reconfig_cost":
        m = re.fullmatch(r"(lfc|fcfs|fcfs-preempt)-s([0-9.]+)", arm)
        return (SCHED_SERIES[m.group(1)], float(m.group(2)), f"fcfs-s{m.group(2)}", arm) if m else None
    if exp == "volatility":
        if arm == "lfc":
            return 4, 0.0, "fcfs", "lfc"
        if arm in ("fcfs", "fcfs-preempt"):
            return SCHED_SERIES[arm], 0.0, "fcfs", arm
        m = re.fullmatch(r"lfc-clip([0-9.]+)", arm)
        return (1, float(m.group(1)), "fcfs", "lfc") if m else None
    if exp == "misconfiguration":
        m = re.fullmatch(r"lfc-p([0-9.]+)", arm)
        return (1, round((float(m.group(1)) - 1.0) * 100, 6), "fcfs", "lfc-p1.00") if m else None
    sys.exit(f"unknown experiment {exp}")


def units(arm_dir: Path, prefix: str):
    if not arm_dir.is_dir():
        return
    for u in sorted(p for p in arm_dir.iterdir() if p.is_dir() and p.name.startswith(prefix)):
        if ".r" in u.name:  # extra identical-input repetitions from `lc run --reps`
            print(f"note: ignoring repetition {arm_dir.name}/{u.name}", file=sys.stderr)
            continue
        if not (u / "stats.csv").is_file():
            print(f"WARN: {arm_dir.name}/{u.name} has no stats.csv; skipped", file=sys.stderr)
            continue
        yield u, json.loads((u / "run_metadata.json").read_text()), \
            list(csv.DictReader((u / "stats.csv").open(newline="")))


def span_ms(path: Path) -> float:
    if not path.is_file():
        return 0.0
    total = 0.0
    for r in csv.DictReader(path.open(newline="")):
        total += max(0.0, float(r["xhigh"]) - float(r["xlow"]))
    return total


def reconfig_share(unit: Path, app: str, app_id: int) -> float:
    """reconfiguring node-ms / held node-ms of one tenant instance (0 if it held nothing)."""
    suffix = f"_{app}_{app_id}.csv"
    held = sum(span_ms(p) for p in (unit / "per_app").glob(f"*{suffix}"))
    reconf = sum(span_ms(p) for p in (unit / "per_app_reconfig").glob(f"*{suffix}"))
    return min(1.0, reconf / held) if held > 0 else 0.0


def alone_map(arm_dir: Path) -> dict:
    m = {}
    for u, md, rows in units(arm_dir, "baseline_"):
        if len(rows) != 1:
            sys.exit(f"{u}: expected one stats row in an alone-run, found {len(rows)}")
        r = rows[0]
        m[(int(md["rep_run"]), str(md["app"]), int(md["app_slot"]))] = (
            float(r[FIELD]), reconfig_share(u, r["app"], int(r["app_id"])))
    return m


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


# ---- alone-run lookup (same block in subscription_ratio, the sweeps and topology) ----
# Normal rule: the alone-run with the same (rep, app, slot) in the denominator arm.
#   - missing although `lc list` expects it -> problem (stop, or leave the run out)
#   - present with value 0                  -> problem, reported by name (never replaced)
#   - no such alone-run in the plan (a 3rd instance of an app when the plan has 2 alone
#     slots per app)                         -> mean of that app's alone-runs of the same rep,
#     counted and printed; a problem if one of those is 0 or there is none
# --fill-alone: a missing or zero alone-run is replaced by the
#   mean of the app's positive alone-runs of that rep (else of any rep). Every
#   replacement is counted and printed.


def _slo(v):
    return v[0] if isinstance(v, tuple) else v


def _mean(vals):
    if isinstance(vals[0], tuple):
        return tuple(sum(x[i] for x in vals) / len(vals) for i in range(len(vals[0])))
    return sum(vals) / len(vals)


def resolve_alone(m, rep, app, slot, arm, expected, fill_alone, log):
    """-> (alone value, None) or (None, problem text)."""
    exact = m.get((rep, app, slot))
    name = f"{arm}/baseline_run_{rep:03d}_{app}_slot_{slot:02d}"
    if exact is not None and _slo(exact) > 0.0:
        return exact, None
    if fill_alone:
        pool = ([v for (r, a, _), v in m.items() if r == rep and a == app and _slo(v) > 0.0]
                or [v for (_, a, _), v in m.items() if a == app and _slo(v) > 0.0])
        if not pool:
            return None, f"no positive alone-run of {app} in {arm}"
        why = "slo_rate 0" if exact is not None else ("missing" if name in expected else "not in the plan")
        log.setdefault("filled", []).append(f"{name} ({why})")
        return _mean(pool), None
    if exact is not None:
        return None, f"alone-run {name} has {FIELD} 0"
    if name in expected:
        return None, f"alone-run {name} is missing"
    same_rep = [v for (r, a, _), v in m.items() if r == rep and a == app]
    if not same_rep or any(_slo(v) <= 0.0 for v in same_rep):
        return None, f"{app} slot {slot} has no alone-run in the plan, and the alone-runs of {app} in rep {rep} of {arm} are missing or 0"
    log.setdefault("unplanned", set()).add(f"{arm}: {app} slot {slot}, rep {rep} ({len(same_rep)} alone-runs)")
    return _mean(same_rep), None


def report_alone_log(log, fill_alone):
    if fill_alone:
        f = log.get("filled", [])
        kinds = {k: sum(1 for x in set(f) if x.endswith(f"({k})")) for k in ("missing", "slo_rate 0", "not in the plan")}
        print(f"[fill-alone] {len(f)} tenant value(s) normalised by a filled-in mean of the app's alone-runs; "
              f"alone-runs filled in: {kinds['missing']} missing, {kinds['slo_rate 0']} with slo_rate 0, "
              f"{kinds['not in the plan']} not in the plan" + (":" if f else ""), file=sys.stderr)
        for x in sorted(set(f)):
            print(f"[fill-alone]   {x}: used {f.count(x)} time(s)", file=sys.stderr)
    for x in sorted(log.get("unplanned", ())):
        print(f"[note] no alone-run planned for {x}; used the mean of that app's alone-runs of the same rep",
              file=sys.stderr)
# ---- end of alone-run lookup ----


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("experiment")
    ap.add_argument("data", type=Path)
    ap.add_argument("-o", "--out", type=Path, default=None)
    ap.add_argument("--vars", type=Path, default=None)
    ap.add_argument("--allow-partial", action="store_true",
                    help="plot what exists; leave out runs that cannot be normalised")
    a = ap.parse_args()
    out = a.out or Path(f"{a.experiment}.dat")
    exp_dir = Path(__file__).resolve().parent.parent / a.experiment
    check_complete(a.data, exp_dir, a.allow_partial, False)
    expected = set(expected_units(exp_dir))
    log, problems, left_out = {}, [], []
    alone_cache: dict = {}
    runs = []  # (series, x, rep, perf, reconf, other)
    per_arm = {}  # (series, x) -> per-arm retention of each run (own alone-runs), printed only
    for arm_dir in sorted(p for p in a.data.iterdir() if p.is_dir()):
        parsed = parse_arm(a.experiment, arm_dir.name)
        if parsed is None:
            continue
        series, x, denom, own = parsed
        for d in (denom, own):
            if d not in alone_cache:
                alone_cache[d] = alone_map(a.data / d)
        amap, omap = alone_cache[denom], alone_cache[own]
        for u, md, rows in units(arm_dir, "exp_"):
            rep = int(md["rep_run"])
            vals, bad, own_vals = [], [], []
            for r in rows:
                base, why = resolve_alone(amap, rep, r["app"], int(r["app_id"]), denom, expected, False, log)
                if why:
                    bad.append(why)
                    continue
                perf = min(1.0, float(r[FIELD]) / base[0])
                ob = omap.get((rep, r["app"], int(r["app_id"])))
                own_vals.append(min(1.0, float(r[FIELD]) / ob[0]) if ob and ob[0] > 0 else None)
                w = reconfig_share(u, r["app"], int(r["app_id"]))
                reconf = min(1.0 - perf, max(0.0, w - base[1]))
                vals.append((perf, reconf, 1.0 - perf - reconf))
            if bad:
                problems += [f"{arm_dir.name}/{u.name}: {w}" for w in bad]
                left_out.append(f"{arm_dir.name}/{u.name}")
                continue
            if vals:
                n = len(vals)
                runs.append((series, x, rep, *(sum(v[i] for v in vals) / n for i in range(3))))
                if own_vals and None not in own_vals:
                    per_arm.setdefault((series, x), []).append(sum(own_vals) / len(own_vals))
    report_alone_log(log, False)
    if problems:
        for x in sorted(set(problems)):
            print(f"[check] {x}", file=sys.stderr)
        if not a.allow_partial:
            sys.exit(f"summarise.py: {len(left_out)} contended run(s) cannot be normalised (reasons above); "
                     "pass --allow-partial to leave them out")
        print(f"[partial] left out {len(left_out)} contended run(s): {', '.join(left_out)}", file=sys.stderr)
    if not runs:
        sys.exit(f"no normalisable contended runs under {a.data}")
    runs.sort()
    with out.open("w") as f:
        f.write(f"# {a.experiment}: generated by summarise.py from {a.data.name}/\n")
        f.write("# block 0: series x rep perf reconfig other   (one row per contended run)\n")
        for s, x, rep, p, rc, o in runs:
            f.write(f"{s} {x:g} {rep} {p:.6f} {rc:.6f} {max(0.0, 1 - round(p, 6) - round(rc, 6)):.6f}\n")
        f.write("\n\n# block 1: series x n mean median min max perf reconfig other   (means over runs)\n")
        points = {}
        for s, x, rep, p, rc, o in runs:
            points.setdefault((s, x), []).append((p, rc))
        for (s, x), v in sorted(points.items()):
            ps = [t[0] for t in v]
            mp, mr = round(statistics.mean(ps), 6), round(statistics.mean(t[1] for t in v), 6)
            f.write(f"{s} {x:g} {len(v)} {mp:.6f} {statistics.median(ps):.6f} {min(ps):.6f} {max(ps):.6f} "
                    f"{mp:.6f} {mr:.6f} {max(0.0, 1 - mp - mr):.6f}\n")
    print(f"wrote {out}: {len(runs)} runs, {len(points)} points")
    for (s, x), v in sorted(points.items()):
        pa = per_arm.get((s, x))
        print(f"  series {s} x={x:g}: n={len(v)} mean retention {statistics.mean(t[0] for t in v):.3f}")
    if a.vars:
        xs = sorted({x for (s, x) in points if s == 1})
        ref = {k: statistics.mean(t[0] for t in v) for (k, _), v in points.items() if k in (2, 3, 4)
               and len({xx for (ss, xx) in points if ss == k}) == 1}
        a.vars.write_text(
            f"XS='{' '.join(f'{x:g}' for x in xs)}'\n"
            + "".join(f"REF{k}={ref[k]:.6f}\n" for k in sorted(ref)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

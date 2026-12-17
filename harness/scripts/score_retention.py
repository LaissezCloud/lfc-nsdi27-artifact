#!/usr/bin/env python3
"""Score subscription-ratio (eq1_2-style) runs for every arm with ONE metric definition.

usage: score_retention.py --arm lfc=DIR --arm fcfs=DIR --arm fcfs-preempt=DIR
                          [--ref fcfs] [--field goal_attainment] [--json OUT.json]

Each DIR holds one directory per unit (baseline_* alone-runs and exp_* shared runs), each
with stats.csv and run_metadata.json: a raw campaign directory, or <out>/<arm> of `./lc run`.

Metric (fixed before the evaluation runs):
  performance   p = stats.csv[FIELD] (default goal_attainment: inference = fraction of its
                requests served within the 30-tick latency target (goal_attainment_windows:
                fraction of 30-tick windows without a shortfall), batch = completed fraction of its work by
                the deadline, training = completed fraction of its 20 epochs by the horizon;
                "normalized progress toward the deadline" / "fraction ... meeting the latency
                objective", paper, Evaluation, Metrics). --field slo_rate scores slo_rate instead.
  PRIMARY       retention = min(1, p_shared / p_alone[REF]) with ONE alone denominator per
                (seed, app, slot) shared by all arms: the tenant alone under the REF arm
                (default fcfs). Run value = mean over the run's tenants.
  per-arm       the denominator is the alone-run of the SAME arm.
  Denominator lookup (both): exact (rep, app, slot); if missing or 0, the mean of that
                app's positive alone values of the same rep, else of any rep.
                Every fallback is counted and listed.
Also reported: uncapped retention and the number of capped rows, absolute p per tenant type,
tenants that never got a node (resource_exchanges == 0; split by cause when the unit has
tenant logs, else "cause unknown"), spend (total_spend), and from the budget columns
(bankrupt, budget_exhausted_tick, unpaid_node_ticks) the tenants that ran out of budget
and the node-ticks they held unpaid while their nodes drained. Paired per-rep differences
between arms come with a 95% t interval. If metrics disagree on the sign of an arm
difference, it is printed as DISAGREE.
Python 3 standard library only.
"""
import argparse
import csv
import json
import math
import re
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262,
       10: 2.228, 11: 2.201, 12: 2.179, 14: 2.145, 19: 2.093, 29: 2.045}


def tcrit(df):
    if df in T95:
        return T95[df]
    ks = [k for k in T95 if k <= df]
    return T95[max(ks)] if ks else float("nan")


def fnum(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def load_units(d: Path):
    out = []
    for u in sorted(p for p in d.iterdir() if p.is_dir()):
        if u.name.startswith("."):
            continue
        if not (u / "stats.csv").is_file() or not (u / "run_metadata.json").is_file():
            if u.name.startswith(("baseline_", "exp_")):
                print(f"WARN: {d.name}/{u.name}: no stats.csv/run_metadata.json; skipped", file=sys.stderr)
            continue
        md = json.loads((u / "run_metadata.json").read_text())
        rows = list(csv.DictReader((u / "stats.csv").open(newline="")))
        out.append((u, md, rows))
    return out


# A refusal at the floor price (0.01) is the tenant declining ("not useful /
# not affordable at the posted price"), not the market refusing its price.
REFUSE_PAT = re.compile(r"market refused BUY .* at ([0-9.]+)")
FLOOR = 0.0105
SECTION = re.compile(r"^===== docker logs (\S+) =====")


def no_node_cause(unit: Path, app: str, app_id: str):
    """For a tenant that never got a node: 'refused on price' if its container log
    (the "===== docker logs <ns>_<app>_<id> =====" section of the unit log written by
    ./lc) shows a market refusal, 'no free node' if its log is there and shows none,
    None (= cause unknown) if the unit has no container logs."""
    key = f"_{app}_{app_id}"
    found = False
    for lf in sorted(unit.glob("logs/*.log")):
        cur = None
        try:
            for line in lf.open(errors="replace"):
                m = SECTION.match(line)
                if m:
                    cur = m.group(1)
                    continue
                if line.startswith("===== end docker logs"):
                    cur = None
                    continue
                if cur and cur.endswith(key):
                    found = True
                    m2 = REFUSE_PAT.search(line)
                    if m2 and float(m2.group(1)) > FLOOR:
                        return "refused on price"
        except OSError:
            continue
    return "no free node / declined" if found else None


REPEAT = re.compile(r"\.r(\d+)$")


def repeat_index(u: Path) -> int:
    """`./lc run --reps R` repeats a unit with identical inputs as <unit>.r<k>."""
    m = REPEAT.search(u.name)
    return int(m.group(1)) if m else 1


def alone_map(units, field):
    """(rep, app, slot) -> alone value; identical-input repeats are averaged."""
    acc = defaultdict(list)
    for u, md, rows in units:
        if md.get("kind") != "baseline" or not rows:
            continue
        acc[(int(md["rep_run"]), md["app"], int(md["app_slot"]))].append(fnum(rows[0].get(field)))
    return {k: sum(v) / len(v) for k, v in acc.items()}


def lookup(m, rep, app, slot):
    v = m.get((rep, app, slot))
    if v is not None and v > 0:
        return v, False
    same = [x for (r, a, _), x in m.items() if r == rep and a == app and x > 0]
    anyr = [x for (_, a, _), x in m.items() if a == app and x > 0]
    pool = same or anyr
    return (sum(pool) / len(pool) if pool else None), True


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else float("nan")


def ci(diffs):
    diffs = [d for d in diffs if not math.isnan(d)]  # an arm without its own alone runs gives nan per-arm values
    n = len(diffs)
    if n == 0:
        return float("nan"), float("nan"), float("nan")
    m = sum(diffs) / n
    if n < 2:
        return m, float("nan"), float("nan")
    h = tcrit(n - 1) * st.stdev(diffs) / math.sqrt(n)
    return m, m - h, m + h


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--arm", action="append", required=True, help="NAME=DIR")
    ap.add_argument("--ref", default="fcfs", help="arm whose alone-runs are the shared denominator")
    ap.add_argument("--field", default="goal_attainment")
    ap.add_argument("--json", type=Path)
    a = ap.parse_args()

    arms = {}
    for spec in a.arm:
        name, _, d = spec.partition("=")
        arms[name] = load_units(Path(d))
    if a.ref not in arms:
        sys.exit(f"reference arm {a.ref!r} not given")
    alone = {arm: alone_map(us, a.field) for arm, us in arms.items()}
    ref = alone[a.ref]

    rows = []  # one per tenant of a shared run
    fallbacks = []
    for arm, us in arms.items():
        for u, md, rs in us:
            if md.get("kind") != "experiment":
                continue
            rep, grp = int(md["rep_run"]), str(md.get("ratio_key") or md.get("ratio_label"))
            sample = f"{rep}.{repeat_index(u)}"  # identical-input repeats are separate samples
            for r in rs:
                app, aid = r["app"], int(r["app_id"])
                p = fnum(r.get(a.field))
                d_ref, fb1 = lookup(ref, rep, app, aid)
                d_own, fb2 = lookup(alone[arm], rep, app, aid)
                if fb1:
                    fallbacks.append(f"shared denom {a.ref} rep{rep} {app}_{aid} -> {d_ref}")
                if fb2:
                    fallbacks.append(f"per-arm denom {arm} rep{rep} {app}_{aid} -> {d_own}")
                exch = int(fnum(r.get("resource_exchanges")))
                rows.append({
                    "arm": arm, "group": grp, "ratio": md.get("ratio_value"), "rep": sample, "unit": u.name,
                    "app": app, "app_id": aid, "p": p,
                    "denom_shared": d_ref, "denom_own": d_own,
                    "ret_uncapped": (p / d_ref) if d_ref else None,
                    "ret": min(1.0, p / d_ref) if d_ref else None,
                    "ret_perarm": min(1.0, p / d_own) if d_own else None,
                    "spend": fnum(r.get("total_spend")), "exchanges": exch,
                    "bankrupt": str(r.get("bankrupt", "")).lower() == "true",
                    "exhausted_tick": r.get("budget_exhausted_tick", ""),
                    "unpaid": fnum(r.get("unpaid_node_ticks")),
                    "no_node": exch == 0,
                    "no_node_cause": no_node_cause(u, app, r["app_id"]) if exch == 0 else None,
                })

    out = {"field": a.field, "ref": a.ref, "rows": rows, "fallbacks": fallbacks}
    P = print
    P(f"# score_retention  field={a.field}  shared denominator = alone under '{a.ref}'")
    P("\n## Alone-run performance by arm (same seeds; a tenant alone should score the same under every arm)")
    apps = sorted({k[1] for m in alone.values() for k in m})
    P("app            " + "".join(f"{arm:>16}" for arm in arms))
    for app in apps:
        line = f"{app:15}"
        for arm in arms:
            vals = [v for (r, ap_, s), v in alone[arm].items() if ap_ == app]
            line += f"{mean(vals):>10.3f} (n={len(vals)})" if vals else f"{'-':>16}"
        P(line)
    keys = sorted({k for m in alone.values() for k in m})
    diffs = []
    for k in keys:
        vs = {arm: alone[arm].get(k) for arm in arms}
        known = [v for v in vs.values() if v is not None]
        if len(known) > 1 and max(known) - min(known) > 0.05:
            diffs.append(f"  rep{k[0]} {k[1]}_slot{k[2]}: " + ", ".join(f"{arm}={v:.3f}" if v is not None else f"{arm}=-" for arm, v in vs.items()))
    P(f"alone values differing by > 0.05 across arms: {len(diffs)}")
    for d in diffs:
        P(d)

    groups = sorted({r["group"] for r in rows})
    run_vals = defaultdict(dict)  # (metric, group, arm) -> {rep: value}
    for metric, key in (("primary", "ret"), ("per-arm", "ret_perarm"), ("absolute", "p"), ("uncapped", "ret_uncapped")):
        by = defaultdict(list)
        for r in rows:
            by[(r["group"], r["arm"], r["rep"])].append(r[key])
        for (g, arm, rep), vs in by.items():
            run_vals[(metric, g, arm)][rep] = mean(vs)

    P("\n## Run means per group and arm (mean over runs of the mean over tenants)")
    P(f"{'group':6} {'arm':13} {'runs':>4} {'PRIMARY':>8} {'uncapped':>8} {'per-arm':>8} {'absolute':>8} {'capped':>6} {'no-node':>8} {'spend/run':>9}")
    for g in groups:
        for arm in arms:
            rr = [r for r in rows if r["group"] == g and r["arm"] == arm]
            if not rr:
                continue
            nruns = len({r["rep"] for r in rr})
            spend_run = mean([sum(x["spend"] for x in rr if x["rep"] == rep) for rep in {r["rep"] for r in rr}])
            capped = sum(1 for r in rr if r["ret_uncapped"] is not None and r["ret_uncapped"] > 1.0)
            vals = [mean(run_vals[(m, g, arm)].values()) for m in ("primary", "uncapped", "per-arm", "absolute")]
            P(f"{g:6} {arm:13} {nruns:>4} " + " ".join(f"{v:>8.3f}" for v in vals)
              + f" {capped:>6} {sum(r['no_node'] for r in rr):>4}/{len(rr):<3} {spend_run:>9.1f}")

    P("\n## Per tenant type")
    P(f"{'group':6} {'arm':13} {'app':10} {'n':>3} {'absolute':>8} {'PRIMARY':>8} {'per-arm':>8} {'no-node':>7} {'causes':24} {'spend':>8} {'bankrupt':>8} {'unpaid':>6}")
    for g in groups:
        for arm in arms:
            for app in apps:
                rr = [r for r in rows if r["group"] == g and r["arm"] == arm and r["app"] == app]
                if not rr:
                    continue
                causes = defaultdict(int)
                for r in rr:
                    if r["no_node"]:
                        causes[r["no_node_cause"] or "cause unknown"] += 1
                cs = ",".join(f"{k}:{v}" for k, v in sorted(causes.items())) or "-"
                P(f"{g:6} {arm:13} {app:10} {len(rr):>3} {mean([r['p'] for r in rr]):>8.3f} {mean([r['ret'] for r in rr]):>8.3f} "
                  f"{mean([r['ret_perarm'] for r in rr]):>8.3f} {sum(r['no_node'] for r in rr):>7} {cs:24} {mean([r['spend'] for r in rr]):>8.1f}"
                  f" {sum(r['bankrupt'] for r in rr):>8} {mean([r['unpaid'] for r in rr]):>6.1f}")

    P("\n## Paired per-rep differences (95% t interval)")
    armlist = list(arms)
    pairs = [(x, y) for i, x in enumerate(armlist) for y in armlist[i + 1:]]
    out["paired"] = []
    for g in groups:
        for x, y in pairs:
            signs = {}
            for metric in ("primary", "per-arm", "absolute"):
                vx, vy = run_vals[(metric, g, x)], run_vals[(metric, g, y)]
                reps = sorted(set(vx) & set(vy))
                d = [vx[k] - vy[k] for k in reps]
                if not d:
                    continue
                m, lo, hi = ci(d)
                pos = sum(1 for v in d if v > 0)
                signs[metric] = (m > 0) - (m < 0)
                P(f"{g:6} {x}-{y:13} {metric:9} n={len(d)} mean={m:+.3f} CI=[{lo:+.3f},{hi:+.3f}] {x}>{y} in {pos}/{len(d)}")
                out["paired"].append({"group": g, "a": x, "b": y, "metric": metric, "n": len(d), "mean": m, "lo": lo, "hi": hi, "pos": pos})
            if len(set(s for s in signs.values() if s != 0)) > 1:
                P(f"{g:6} {x}-{y:13} DISAGREE: metrics give different signs {signs}")

    P("\n## Tenants that ran out of budget (tick the budget ran out; unpaid node-ticks while draining)")
    br = [r for r in rows if r["bankrupt"]]
    for r in br:
        P(f"  {r['arm']:13} {r['unit']} {r['app']}_{r['app_id']}: tick {r['exhausted_tick']}, spend {r['spend']:.1f}, unpaid node-ticks {r['unpaid']:.0f}")
    if not br:
        P("  none (or the units predate the budget columns)")

    P(f"\n## Denominator fallbacks: {len(fallbacks)}")
    for f in fallbacks:
        P("  " + f)
    if a.json:
        a.json.write_text(json.dumps(out, indent=1, default=str) + "\n")


if __name__ == "__main__":
    main()

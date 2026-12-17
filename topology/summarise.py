#!/usr/bin/env python3
"""Summarise the topology experiment (training job's topology-aware bidding off/on).

usage: summarise.py DATA_DIR [-o OUT_PREFIX] [--pair rdma|nordma|topo|arrive0] [--scaleout F] [--trace-rep N|median] [--vars OUT.vars]
                    [--allow-partial]

DATA_DIR holds <pair>-off/ and <pair>-on/ (as written by `./lc run topology --out DATA_DIR`).
For every contended run of the pair it reports the training job's
  goal (share of its work done), work, ticks it ran (exec_time), finish tick (= exec_time if it reached its
  goal, else '-'), throughput (work per tick over the run), spend, spend per unit of work,
  the nodes it held at its widest point with their scale-up domains, and the model throughput of that
  configuration as a fraction of the best possible (co-located), the localities it asked for,
  and how many nodes were free (and in how many complete scale-up domains) when it first asked.
Writes
  OUT_PREFIX.dat         block 0: arm rep goal throughput spend_per_work finish   (arm 1 = off, 2 = on)
                         block 1: rep on/off throughput, goal, spend-per-work (off/on) ratios
                         block 2: rep throughput_off throughput_on finish_off finish_on
  OUT_PREFIX_trace.dat   placement of one run per arm (rep --trace-rep, default: the median rep by on/off
                         throughput ratio) in the layout of the paper's Figure 9; see write_trace().
Completeness: every unit of the setting that `./lc list topology` prints must be present, else the
script stops and lists the missing ones; --allow-partial summarises the seeds that exist.
Python 3 standard library only.
"""
import argparse
import csv
import json
import math
import re
import statistics
import sys
from pathlib import Path

ETA = lambda n: 1.0 / (1.0 + 0.05 * (n - 1)) if n > 1 else 1.0
SCALEOUT = 0.71  # fttrain_fsm.go trainScaleOutMultiplier; set per setting in main()
LEAD = 50  # ticks shown before the training job's first node
SETTING_FACTOR = {"rdma": 0.71, "nordma": 0.41, "topo": 0.71, "arrive0": 0.71}


def domains_of(cluster):
    return {n["name"]: (n["scale_out"], n["scale_up"]) for n in cluster}


def model_tput(nodes, dom):
    """Locality law of fttrain_fsm.go for one H100-only scale-out group."""
    n = len(nodes)
    if n == 0:
        return 0.0
    if n == 1:
        return 1.0
    t = 0.0
    for a in nodes:
        peers = [b for b in nodes if b != a]
        t += 1.0 if any(dom[b] == dom[a] for b in peers) else SCALEOUT
    return t * ETA(n)


def read_spans(path):
    if not path.is_file():
        return []
    return [(r["label"], int(r["xlow"]), int(r["xhigh"])) for r in csv.DictReader(path.open(newline=""))]


EVENT = re.compile(r'\{"ts":(\d+),"event":"(add|remove|reconfig_start|reconfig_end)","machine":"([^"]+)"')
SECTION = re.compile(r"===== (end )?docker logs \S+_(\w+-app)_(\d+) =====")


def log_spans(u):
    """Holding spans per tenant from the container logs in the unit log. The harness's per_app/*.csv
    misses events whose JSON line is glued to a preceding message without a newline (the inference
    tenant's refused A100 requests on an H100-only cluster), and spans still open at the end."""
    log = next((u / "logs").glob("exp_*.log"), None)
    spans, recon = {}, {}
    if log is None:
        return spans, recon
    cur, starts, rstarts, last = None, {}, {}, 0
    for line in log.open(errors="replace"):
        m = SECTION.search(line)
        if m:
            if m.group(1) and cur is not None:  # end of section: close open spans at the last event
                for mach, t in starts.items():
                    spans.setdefault(cur, []).append((mach, t, last))
            cur = None if m.group(1) else (m.group(2), int(m.group(3)))
            starts, rstarts = {}, {}
            continue
        if cur is None:
            continue
        for ts, ev, mach in EVENT.findall(line):
            ts = int(ts)
            last = max(last, ts)
            if ev == "add":
                starts[mach] = ts
            elif ev == "remove" and mach in starts:
                spans.setdefault(cur, []).append((mach, starts.pop(mach), ts))
            elif ev == "reconfig_start":
                rstarts[mach] = ts
            elif ev == "reconfig_end":
                recon.setdefault(cur, []).append((mach, starts.get(mach, rstarts.get(mach, ts)), ts))
    return spans, recon


def unit_dirs(arm_dir):
    if not arm_dir.is_dir():
        return []
    return sorted(p for p in arm_dir.iterdir()
                  if p.is_dir() and p.name.startswith("exp_") and ".r" not in p.name and (p / "stats.csv").is_file())


def analyse(u, dom):
    meta = json.loads((u / "run_metadata.json").read_text())
    rep = (meta.get("metadata") or meta).get("rep_run") or int(re.search(r"run_(\d+)", u.name).group(1))
    stats = list(csv.DictReader((u / "stats.csv").open(newline="")))
    tr = [r for r in stats if r["app"] == "train-app"][0]
    per_app, recon = log_spans(u)
    if not per_app:  # fall back to the harness's per_app/*.csv
        for f in (u / "per_app").glob("*.csv"):
            m = re.search(r"_(\w+-app)_(\d+)\.csv$", f.name)
            per_app[(m.group(1), int(m.group(2)))] = read_spans(f)
        for f in (u / "per_app_reconfig").glob("*.csv"):
            m = re.search(r"_(\w+-app)_(\d+)\.csv$", f.name)
            recon[(m.group(1), int(m.group(2)))] = read_spans(f)
    train = per_app.get(("train-app", 1), [])
    # widest simultaneous configuration of the training job
    events = sorted({t for _, a, b in train for t in (a, b)})
    best = (0, [], 0.0)
    for t in events:
        held = sorted({lab for lab, a, b in train if a <= t < b})
        if len(held) > len(best[1]):
            best = (t, held, model_tput(held, dom))
    full = model_tput([f"x{i}" for i in range(len(best[1]))], {f"x{i}": (0, 0) for i in range(len(best[1]))})
    # occupancy by others when the training job first got a node
    t_first = min((a for _, a, _ in train), default=None)
    free, free_pairs = None, None
    if t_first is not None:
        busy = {lab for (app, _), sp in per_app.items() if app != "train-app" for lab, a, b in sp if a < t_first < b}
        freen = [n for n in dom if n not in busy]
        free = len(freen)
        doms = {}
        for n in freen:
            doms.setdefault(dom[n], []).append(n)
        free_pairs = sum(1 for v in doms.values() if len(v) >= 2)
    log = next((u / "logs").glob("exp_*.log"), None)
    picks = []
    if log:
        for line in log.open(errors="replace"):
            m = re.search(r"app=train-app_1 tick=(\d+) grow pick=(\S+) locality=(\S+) relTo=(\S*)", line)
            if m:
                picks.append(f"{m.group(3)}{'@' + m.group(4) if m.group(4) else ''}")
    try:
        spt = float(json.loads((u / "unit.json").read_text())["config"]["env"]["INFER_APP_TRACE_SEC_PER_TICK"])
    except (OSError, ValueError, KeyError, TypeError):
        spt = None
    work, ticks = float(tr["work_done"]), int(tr["exec_time"])
    goal = float(tr["goal_attainment"])
    spend = float(tr["total_spend"])
    # tick period from the job's own spans: wall ms of its run / its ticks
    t_end = max((b for _, _, b in train), default=None)
    period = (t_end - t_first) / ticks if t_first is not None and ticks else 100.0
    return {
        "rep": rep, "unit": u, "goal": goal, "work": work, "ticks": ticks,
        "finish": ticks if goal >= 0.999 else None,
        # stats.csv at the end of the run (the deadline): slo_pass = the job finished; otherwise goal_attainment
        # is its share of the work done (work_done over the job's total work, below 1 and so not capped)
        "done": tr["slo_pass"] == "True",
        # not finished: ticks it would need at its average rate (work / goal = the job's total work)
        "proj": ticks if goal >= 0.999 else (ticks * (work / goal) / work if work and goal else None), "tput": work / ticks if ticks else 0.0,
        "spend": spend, "spw": spend / work if work else float("nan"),
        "exhausted": tr.get("budget_exhausted_tick") or "", "held": best[1],
        "held_doms": [dom[n][1] for n in best[1]], "frac": best[2] / full if full else 0.0,
        "picks": picks, "free": free, "free_pairs": free_pairs,
        "per_app": per_app, "recon": recon, "t0": t_first, "t_end": t_end, "period": period, "sec_per_tick": spt,
        "others": {k: float(r["goal_attainment"]) for r in stats for k in [f"{r['app']}_{r['app_id']}"] if r["app"] != "train-app"},
    }


def write_trace(path, trace_rep, runs, dom):
    """Placement of one seed per arm in the layout of the paper's eq1_4_topo_stack.gp: dataset 0 =
    topology-oblivious (off), dataset 1 = topology-aware (on). Rows (y = 1..n) are the nodes of the cluster,
    the same in both datasets, so that nodes of one scale-up domain (dN) are next to each other. Columns as in the paper's
    eq1_4_topo_{bad,good}.dat:
      1 node y t0 t1   training job holds the node        2 node y t0 t1   another tenant holds it
      3 node y t0 t1   training job reconfigures on it    4 node y t0 t1   another tenant reconfigures
      5 x y            training job moves (from node released to node configured); 6 the same for others
      7 x y_from y_to  training job's nodes synchronise (consecutive held nodes, at a quarter of the
                       interval in which it held its widest configuration after its last reconfiguration)
    Datasets end with two blank lines; a blank line inside one only ends a type-5/6 segment.
    Time since LEAD ticks before the training job got its first node, in minutes at the run's INFER_APP_TRACE_SEC_PER_TICK
    seconds of trace per tick (in ticks if a unit does not record it). Returns the variables for the plot."""
    spt = next((r["sec_per_tick"] for r in runs if r and r["sec_per_tick"]), None)
    v = {"XLABEL": "Time (min)" if spt else "Time (ticks)", "XMAX": 0.0}
    with open(path, "w") as f:
        f.write(f"# rep {trace_rep}; dataset 0 = topology-oblivious, 1 = topology-aware; {v['XLABEL']} since "
                f"{LEAD} ticks before the training job's first node\n# block node|x y t0|y_to t1\n")
        for r, tag in zip(runs, ("OFF", "ON")):
            v[f"MISS_{tag}"] = int(r is None)
            if r is None:
                v[f"YTICS_{tag}"], v[f"NY_{tag}"] = "", 1
                f.write("0 none 0 0 0\n\n\n")
                continue
            p = r["period"]
            t0 = r["t0"] - LEAD * p
            tm = lambda ms: max(0.0, (ms - t0) / p) * (spt / 60.0 if spt else 1.0)
            train = r["per_app"].get(("train-app", 1), [])
            rows = sorted(dom)
            y = {n: i + 1 for i, n in enumerate(rows)}
            v[f"YTICS_{tag}"] = ", ".join(f'\\"{n.split("_")[0]}.{int(n.split("_")[-1])} (d{dom[n][1]})\\" {y[n]}' for n in rows)
            v[f"NY_{tag}"] = max(1, len(rows))
            v["XMAX"] = max(v["XMAX"], tm(r["t_end"]))
            recon = r["recon"]
            for blk, mine in ((1, True), (2, False)):
                for (app, idx), sp in sorted(r["per_app"].items()):
                    if (app == "train-app") == mine:
                        for lab, x0, x1 in sp:
                            if lab in y and x1 > t0:
                                f.write(f"{blk} {lab} {y[lab]} {tm(x0):.3f} {tm(x1):.3f}\n")
            for blk, mine in ((3, True), (4, False)):
                for (app, idx), sp in sorted(recon.items()):
                    if (app == "train-app") == mine:
                        for lab, x0, x1 in sp:
                            if lab in y and x1 > t0:
                                f.write(f"{blk} {lab} {y[lab]} {tm(x0):.3f} {tm(x1):.3f}\n")
            for blk, mine in ((5, True), (6, False)):
                for (app, idx), sp in sorted(r["per_app"].items()):
                    if (app == "train-app") != mine:
                        continue
                    sp = sorted(sp, key=lambda s: s[1])
                    rend = {lab: x1 for lab, _, x1 in recon.get((app, idx), [])}
                    t_last = max(b for _, _, b in sp)
                    for lab, a0, b0 in sp:  # a node released before the tenant's end, then the next node it got
                        if b0 >= t_last - 2 * p or lab not in y:
                            continue
                        nxt = next(((l2, a2) for l2, a2, _ in sp if l2 != lab and a2 >= b0 - 2 * p), None)
                        if nxt and nxt[0] in y and b0 > t0:
                            f.write(f"{blk} {tm(b0):.3f} {y[lab]}\n{blk} {tm(max(nxt[1], rend.get(nxt[0], nxt[1]))):.3f} {y[nxt[0]]}\n\n")
            # widest configuration after the last reconfiguration of the training job
            r_end = max((x1 for _, _, x1 in recon.get(("train-app", 1), [])), default=t0)
            ev = sorted({t for _, a0, b0 in train for t in (a0, b0)} | {r_end})
            best, span = 0, None
            for ta, tb in zip(ev, ev[1:]):
                if ta < r_end:
                    continue
                n = sum(1 for _, a0, b0 in train if a0 <= ta and b0 >= tb)
                if n > best:
                    best, span = n, (ta, tb)
                elif n == best and span and ta == span[1]:
                    span = (span[0], tb)
            if span and best > 1:
                held = sorted({y[lab] for lab, a0, b0 in train if a0 <= span[0] and b0 >= span[1]})
                xs = tm((3 * span[0] + span[1]) / 4)
                for ya, yb in zip(held, held[1:]):
                    f.write(f"7 {xs:.3f} {ya} {yb}\n")
            f.write("\n\n")
    v["XMAX"] = round(1.02 * v["XMAX"], 3) or 1
    rows = sorted(dom)
    v["DOMS"] = " ".join(str(i + 0.5) for i in range(1, len(rows)) if dom[rows[i]] != dom[rows[i - 1]])
    return v


def check_complete(data: Path, pair: str, allow_partial: bool) -> None:
    """Stop with the list of missing units of this setting (unless --allow-partial)."""
    import subprocess
    exp_dir = Path(__file__).resolve().parent
    r = subprocess.run([sys.executable, str(exp_dir.parent / "lc"), "list", str(exp_dir)], capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"summarise.py: `lc list topology` failed:\n{r.stdout}{r.stderr}")
    expected = [l.strip() for l in r.stdout.splitlines() if l.strip().startswith(f"{pair}-")]
    missing = [u for u in expected if not ((data / u / "stats.csv").is_file()
                                           and len((data / u / "stats.csv").read_text().strip().splitlines()) >= 2)]
    print(f"[check] {len(expected) - len(missing)} of {len(expected)} expected units of {pair} present", file=sys.stderr)
    for u in missing:
        print(f"[check] missing: {u}", file=sys.stderr)
    if missing and not allow_partial:
        sys.exit(f"summarise.py: {len(missing)} expected unit(s) missing (listed above). Run them, "
                 "or pass --allow-partial to plot only the seeds that exist.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data")
    ap.add_argument("-o", "--out", default=None)
    ap.add_argument("--pair", default="rdma")
    ap.add_argument("--scaleout", type=float, default=None, help="scale-out factor (default: by pair)")
    ap.add_argument("--trace-rep", default="median")
    ap.add_argument("--vars", default=None)
    ap.add_argument("--allow-partial", action="store_true", help="summarise the seeds that exist")
    ap.add_argument("--cluster", default=str(Path(__file__).resolve().parents[1] / "harness/cluster_configs/cluster.topo6.json"))
    a = ap.parse_args()
    global SCALEOUT
    SCALEOUT = a.scaleout if a.scaleout is not None else SETTING_FACTOR.get(a.pair, 0.71)
    data = Path(a.data)
    check_complete(data, a.pair, a.allow_partial)
    cluster = json.loads(Path(a.cluster).read_text())
    dom = domains_of(cluster)
    res = {}
    for k, arm in enumerate(("off", "on")):
        res[arm] = {r["rep"]: r for r in (analyse(u, dom) for u in unit_dirs(data / f"{a.pair}-{arm}"))}
    reps = sorted(set(res["off"]) & set(res["on"]))
    if not res["off"] and not res["on"]:
        sys.exit(f"summarise.py: no results of {a.pair} under {data}")
    print(f"== setting {a.pair} (scale-out factor {SCALEOUT}): {len(res['off'])} off, {len(res['on'])} on runs ({data.name}/)")
    hdr = "arm rep goal   work  ticks finish proj  tput  spend  spend/work held(scale-up domain) model/best free(pairs) others-goal picks"
    print(hdr)
    for arm in ("off", "on"):
        for rep in sorted(res[arm]):
            r = res[arm][rep]
            held = ",".join(f"{n[-2:]}({d})" for n, d in zip(r["held"], r["held_doms"]))
            oth = " ".join(f"{v:.2f}" for v in r["others"].values())
            print(f"{arm:3} {rep:3} {r['goal']:.3f} {r['work']:6.0f} {r['ticks']:5d} {str(r['finish'] or '-'):>6} {r['proj'] or 0:5.0f} "
                  f"{r['tput']:.3f} {r['spend']:6.0f} {r['spw']:.3f} {held:28} {r['frac']:.2f} "
                  f"{r['free']}({r['free_pairs']}) [{oth}] {' '.join(r['picks'])}"
                  + (f" budget_exhausted@{r['exhausted']}" if r["exhausted"] else ""))
    def ratio(x, y):
        """x / y; NaN if either is missing or not a number or y is 0 (e.g. a job that did no work)"""
        try:
            return x / y if y and math.isfinite(x) and math.isfinite(y) else float("nan")
        except TypeError:
            return float("nan")
    ratios = {}
    for rep in reps:
        ratios[rep] = {
            "tput": ratio(res["on"][rep]["tput"], res["off"][rep]["tput"]),
            "goal": res["on"][rep]["goal"] / res["off"][rep]["goal"] if res["off"][rep]["goal"] else float("inf"),
            "spw": ratio(res["off"][rep]["spw"], res["on"][rep]["spw"]),
            "time": ratio(res["off"][rep]["proj"], res["on"][rep]["proj"]),
            "frac": ratio(res["on"][rep]["frac"], res["off"][rep]["frac"]),
        }
    if reps:
        print("on/off per rep: rep tput goal spend-per-work(off/on) time-to-finish(off/on, projected if unfinished) model-placement")
        for rep in reps:
            q = ratios[rep]
            print(f"  {rep} {q['tput']:.3f} {q['goal']:.3f} {q['spw']:.3f} {q['time']:.3f} {q['frac']:.3f}")
        for key in ("tput", "goal", "spw", "time", "frac"):
            # a ratio that cannot be computed (nan) is listed by seed and left out of these statistics
            v = [ratios[r][key] for r in reps if not math.isnan(ratios[r][key])]
            nan = [r for r in reps if math.isnan(ratios[r][key])]
            print((f"  {key}: mean {statistics.mean(v):.3f} median {statistics.median(v):.3f} min {min(v):.3f} max {max(v):.3f}"
                   f"  gain (>1.01) in {sum(x > 1.01 for x in v)} of {len(v)}" if v else f"  {key}: no seed with a value")
                  + (f"; no value (nan) for rep {', '.join(map(str, nan))}" if nan else ""))
    if a.out is None:
        return
    out = Path(a.out)
    with open(f"{out}.dat", "w") as f:
        f.write("# arm rep goal throughput spend_per_work finish(-1 = not finished)\n")
        for k, arm in enumerate(("off", "on"), start=1):
            for rep in sorted(res[arm]):
                r = res[arm][rep]
                f.write(f"{k} {rep} {r['goal']:.4f} {r['tput']:.4f} {r['spw']:.4f} {r['finish'] or -1}\n")
        f.write("\n\n# rep on/off throughput ratio, goal ratio, spend-per-work ratio (off/on)\n")
        for rep in reps:
            f.write(f"{rep} {ratios[rep]['tput']:.4f} {ratios[rep]['goal']:.4f} {ratios[rep]['spw']:.4f}\n")
        f.write("\n\n# rep throughput_off throughput_on finish_off finish_on (pairs, for the connecting lines)\n")
        for rep in reps:
            o, n = res["off"][rep], res["on"][rep]
            f.write(f"{rep} {o['tput']:.4f} {n['tput']:.4f} {o['finish'] or -1} {n['finish'] or -1}\n")
    if a.trace_rep == "median":
        order = sorted((r for r in reps if not math.isnan(ratios[r]["tput"])), key=lambda r: ratios[r]["tput"])
        # no seed has both arms (partial result): the first seed that exists
        trace_rep = order[(len(order) - 1) // 2] if order else min(set(res["off"]) | set(res["on"]))
    else:
        trace_rep = int(a.trace_rep)
    tv = write_trace(f"{out}_trace.dat", trace_rep, [res["off"].get(trace_rep), res["on"].get(trace_rep)], dom)
    if a.vars:
        Path(a.vars).write_text("".join(f"{k}=\"{v}\"\n" if isinstance(v, str) else f"{k}={v}\n" for k, v in tv.items())
                                + f"TRACE_REP={trace_rep}\nHASPAIRS={int(bool(reps))}\n")
    why = "" if a.trace_rep != "median" else " (median by on/off throughput ratio)" if reps else " (first seed; no seed has both arms)"
    print(f"trace: rep {trace_rep}{why}")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Summarise scalability results into scalability.dat (gnuplot) and scalability.txt.

  python3 summarize.py RUN_DIR      a run.py result dir (points.jsonl, host.json)

scalability.ops: "1"/"0" per operation (buy sell cancel) for present/missing data.
scalability.dat: index 0 = buy, 1 = sell, 2 = cancel; columns
  pool_size  requests_per_sec  avg_latency_ms  stdev_ms  max_ms  n_reps
(mean over repetitions when a point was measured more than once).
  python3 summarize.py --compare RUN_DIR...   several runs, with or without --trees or --no-array:
                                              scalability_parallel.{dat,txt,runs}; index 3*i+0, 1, 2 = buy,
                                              sell, cancel of run i, whose label is line i of .runs
Without --compare, a run that mixes versions is reduced to its points with one tree.
"""
import json
import re
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
OPS = ("buy", "sell", "cancel")


MAX_REJECTED = 0.5  # a point with more rejected than accepted requests is not reported as throughput


def non2xx_share(r: dict):
    """Share of requests answered with a non-2xx status; from wrk's own output if not recorded."""
    if r.get("non2xx_share") is not None:
        return r["non2xx_share"]
    w = r.get("wrk_output", "")
    total = re.search(r"(\d+) requests in", w)
    if not total:
        return None
    bad = re.search(r"Non-2xx or 3xx responses: (\d+)", w)
    return (int(bad.group(1)) if bad else 0) / max(1, int(total.group(1)))


def load(src: str, compare: bool = False) -> tuple[dict, list[str], str]:
    rows = {op: {} for op in OPS}
    notes = []
    run = Path(src)
    host = json.loads((run / "host.json").read_text())
    notes.append(f"CPU {host['cpu_model']} x{host['logical_cpus']} logical, {host.get('mem_total_gb')} GB, "
                 f"kernel {host['kernel']}, docker {host['docker_server']}")
    notes.append("in container: " + "; ".join(host.get("in_container_versions", [])))
    notes.append(f"load average at start: {host.get('loadavg_start')}; at end: {host.get('loadavg_end')}")
    if host.get("other_lcae_containers_at_start"):
        notes.append("other experiment containers were running at start: "
                     + " ".join(host["other_lcae_containers_at_start"]))
    args = host.get("args", {})
    notes.append(f"wrk: {args.get('connections')} connections, {args.get('duration')} per point")
    failed, rejected, unknown = [], [], 0
    pts = [json.loads(line) for line in (run / "points.jsonl").read_text().splitlines() if line.strip()]
    label = "1 tree"
    if not compare and any(not r.get("trees") for r in pts):
        pts = [r for r in pts if not r.get("trees")]
    elif any(r.get("trees") for r in pts):
        n = max(r.get("trees") or 0 for r in pts)
        pts = [r for r in pts if r.get("trees") == n]
        label = f"{n} parallel trees" + ("" if any(r.get("array") for r in pts) else ", no array")
        notes.append(f"parallel_trees.patch: pool split into {n} trees, one per GPU type")
    if label == "1 tree" and not any(r.get("array") for r in pts):
        label = "1 tree, no array"
    for r in pts:
        if not r.get("ok"):
            failed.append(f"{r['op']} {r['cluster_size']}{' trees ' + str(r['trees']) if r.get('trees') else ''} rep {r.get('rep')}: {r.get('error')}")
            continue
        share = non2xx_share(r)
        if share is None:
            unknown += 1
        elif share > MAX_REJECTED:
            rejected.append(f"{r['op']} {r['cluster_size']}{' trees ' + str(r['trees']) if r.get('trees') else ''} rep {r.get('rep')}: {share:.1%} non-2xx")
            continue
        rows[r["op"]].setdefault(r["cluster_size"], []).append(r)
    notes.append(f"failed points: {len(failed)}" + "".join(f"\n  {f}" for f in failed))
    notes.append(f"points left out because more than {MAX_REJECTED:.0%} of requests got a non-2xx answer: "
                 f"{len(rejected)}" + "".join(f"\n  {f}" for f in rejected))
    if unknown:
        notes.append(f"points whose share of non-2xx answers is unknown (wrk output not kept): {unknown}")
    conns = sorted({r["connections"] for r in pts})
    if len(conns) > 1:
        notes.append(f"throughput with {conns[-1]} connections, latency with {conns[0]} connections")
    for op in OPS:  # latency: the runs with the fewest connections, throughput: those with the most
        for size, rs in rows[op].items():
            lat = [r for r in rs if r["connections"] == conns[0]]
            rows[op][size] = [{**r, **{k: l[k] for k in ("avg_ms", "stdev_ms", "max_ms")}}
                              for r, l in zip([r for r in rs if r["connections"] == conns[-1]], lat)]
        rows[op] = {size: rs for size, rs in rows[op].items() if rs}
    return rows, notes, label


def shown(src: str) -> str:
    """The data directory as written into the .dat: relative to the repository root, so that no host path is kept."""
    root = Path(__file__).resolve().parent.parent
    try:
        return str(Path(src).resolve().relative_to(root))
    except ValueError:
        return Path(src).name


def main() -> int:
    args = sys.argv[1:]
    compare = args[:1] == ["--compare"]
    runs = args[1:] if compare else args[-1:]
    name = "scalability_parallel" if compare else "scalability"
    mean = lambda xs: statistics.fmean(float(x) for x in xs)
    labels, missing = [], []
    with open(f"{name}.dat", "w") as f, open(f"{name}.txt", "w") as t:
        for src in runs:
            rows, notes, label = load(src, compare)
            labels.append(label)
            f.write(("\n\n" if len(labels) > 1 else "") + f"# source: {shown(src)}\n# " + "\n# ".join(notes) + "\n")
            t.write((f"{label}\n" if compare else "") + "\n".join(notes) + "\n")
            for op in OPS:
                f.write(f"\n\n# {op}: pool_size requests_per_sec avg_latency_ms stdev_ms max_ms n_reps\n")
                t.write(f"{op}:\n")
                if not rows[op]:
                    f.write("1 NaN NaN NaN NaN 0\n")
                for size in sorted(rows[op]):
                    rs = rows[op][size]
                    rps, avg = mean(r["requests_per_sec"] for r in rs), mean(r["avg_ms"] for r in rs)
                    f.write(f"{size} {rps:.2f} {avg:.4f} {mean(r['stdev_ms'] for r in rs):.4f} "
                            f"{mean(r['max_ms'] for r in rs):.4f} {len(rs)}\n")
                    lo, hi = min(float(r["requests_per_sec"]) for r in rs), max(float(r["requests_per_sec"]) for r in rs)
                    t.write(f"  {size:6d} nodes: {rps:10.1f} req/s (min {lo:.1f}, max {hi:.1f})  "
                            f"mean latency {avg:8.3f} ms  ({len(rs)} rep)\n")
            missing = [op for op in OPS if not rows[op]]
            if missing:
                t.write("no points for: " + ", ".join(missing) + "\n")
    if compare:
        Path(f"{name}.runs").write_text("\n".join(labels) + "\n")
    else:
        Path(f"{name}.ops").write_text(" ".join("0" if op in missing else "1" for op in OPS) + "\n")
    print(Path(f"{name}.txt").read_text(), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Market scalability test (paper Figure 11): throughput and latency of three
market operations against pool size, with wrk.

  python3 scalability/run.py build                 build the test images (needs ./lc build first)
  python3 scalability/run.py run [options]         measure points, one container at a time
  python3 scalability/run.py list [options]        print the points that would run

With --trees 1,2,4,8 a point's pool (--sizes, default 16384) is split into that many
trees, one per GPU type, and the market is the one of image lcae-scale-trees:
laissezcloud/apps/lfc-scheduler with parallel_trees.patch applied (one matching
loop per tree), built only into that image.

The market keeps the order books of a tree in one array (flag -arrayTree); --no-array
runs it with one object per order book, as in the other experiments.

Each point runs in a fresh container lcae-scale-<hex> (market -scaleTest + wrk
inside the same container, talking over localhost). Results go to
<out>/<run-stamp>/: points.jsonl (one JSON line per point), host.json (machine,
load, versions; sessions.jsonl keeps one such record per invocation) and wrklat_<op>.csv. Points already in an existing run dir
given with --resume are skipped. Only the Python 3 standard library is used.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import importlib.machinery
import importlib.util
import json
import os
import platform
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
OPS = ("buy", "sell", "cancel")
SIZES = (1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384)
TREES_SIZE = 16384
POINT_TIMEOUT_S = 3600
PATCHES = {"trees": HERE / "parallel_trees.patch"}


def load_lc():
    loader = importlib.machinery.SourceFileLoader("lc_cli", str(ROOT / "lc"))
    spec = importlib.util.spec_from_loader("lc_cli", loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def sh(cmd, check=True) -> str:
    r = subprocess.run(cmd, capture_output=True, text=True)
    if check and r.returncode != 0:
        sys.exit(f"command failed: {' '.join(cmd)}\n{r.stdout}\n{r.stderr}")
    return r.stdout.strip()


def image_names():
    lc = load_lc()
    tag = lc.source_tag()
    market = lc.image_refs(tag)["lfc"]
    return market, f"lcae-scale:{tag}"


def patched_image(kind: str) -> str:
    """lcae-scale-<kind>:<source digest>-<patch digest>: the scale image with the patched market."""
    tag = load_lc().source_tag()
    return f"lcae-scale-{kind}:{tag}-{hashlib.sha256(PATCHES[kind].read_bytes()).hexdigest()[:8]}"


def image_id(ref: str) -> str | None:
    r = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", ref],
                       capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None


def cmd_build(a) -> int:
    market, scale = image_names()
    if not image_id(market):
        sys.exit(f"{market} not found: run ./lc build first")
    if image_id(scale) and not a.force:
        print(f"{scale} exists (use --force to rebuild)")
        return build_patched(scale, False)
    with tempfile.TemporaryDirectory(prefix="lcae-scale-ctx-") as td:
        ctx = Path(td)
        shutil.copy(HERE / "Dockerfile", ctx / "Dockerfile")
        shutil.copy(HERE / "scale_point.py", ctx / "scale_point.py")
        shutil.copy(ROOT / "harness/scripts/eval/scale_common.py", ctx / "scale_common.py")
        (ctx / "experiments").mkdir()
        for lua in (ROOT / "harness/experiments").glob("AUT_*.lua"):
            shutil.copy(lua, ctx / "experiments" / lua.name)
        r = subprocess.run(["docker", "build", "-t", scale, "--build-arg", f"MARKET_IMAGE={market}", str(ctx)])
    if r.returncode != 0:
        return r.returncode
    print(f"built {scale} ({image_id(scale)})")
    return build_patched(scale, a.force)


def build_patched(scale: str, force: bool) -> int:
    """The same image with the market built from laissezcloud/apps/lfc-scheduler + one of the patches."""
    for kind, patch in PATCHES.items():
        ref = patched_image(kind)
        if image_id(ref) and not force:
            print(f"{ref} exists (use --force to rebuild)")
            continue
        with tempfile.TemporaryDirectory(prefix=f"lcae-scale-{kind}-ctx-") as td:
            ctx = Path(td)
            shutil.copytree(ROOT / "laissezcloud/apps/lfc-scheduler", ctx / "lfc-scheduler")
            shutil.copy(patch, ctx / "market.patch")
            shutil.copy(HERE / "Dockerfile.patched", ctx / "Dockerfile")
            r = subprocess.run(["docker", "build", "-t", ref, "--build-arg", f"SCALE_IMAGE={scale}", str(ctx)])
        if r.returncode != 0:
            return r.returncode
        print(f"built {ref} ({image_id(ref)})")
    return 0


def read_first(path: str) -> str:
    try:
        return Path(path).read_text().strip()
    except OSError:
        return ""


def host_info(scale_img: str, market_img: str) -> dict:
    cpu_model = ""
    for line in read_first("/proc/cpuinfo").splitlines():
        if line.startswith("model name"):
            cpu_model = line.split(":", 1)[1].strip()
            break
    mem_kb = next((int(l.split()[1]) for l in read_first("/proc/meminfo").splitlines()
                   if l.startswith("MemTotal:")), None)
    ver = sh(["docker", "run", "--rm", "--name", f"lcae-scale-ver-{secrets.token_hex(4)}", "--entrypoint", "sh", scale_img, "-c",
              "apk info -v 2>/dev/null | grep -E '^(wrk|python3)-[0-9]'; echo alpine $(cat /etc/alpine-release)"], check=False)
    return {
        "hostname_hash": __import__("hashlib").sha256(platform.node().encode()).hexdigest()[:12],
        "cpu_model": cpu_model,
        "logical_cpus": os.cpu_count(),
        "mem_total_gb": round(mem_kb / 1048576, 1) if mem_kb else None,
        "kernel": platform.release(),
        "docker_server": sh(["docker", "version", "--format", "{{.Server.Version}}"], check=False),
        "python_host": platform.python_version(),
        "image": {"scale": scale_img, "scale_id": image_id(scale_img),
                  "market": market_img, "market_id": image_id(market_img)},
        **{f"parallel_{k}_patch_sha256": hashlib.sha256(p.read_bytes()).hexdigest()
           for k, p in PATCHES.items() if scale_img.startswith(f"lcae-scale-{k}:")},
        "in_container_versions": ver.splitlines(),
    }


def other_lcae_containers() -> list[str]:
    out = sh(["docker", "ps", "--format", "{{.Names}}"], check=False)
    return [n for n in out.split() if n.startswith("lcae-")]


def points(a):
    """(op, size, rep, trees, connections); trees is None without --trees."""
    ops = a.ops.split(",")
    sizes = [int(s) for s in (a.sizes or (str(TREES_SIZE) if a.trees else ",".join(map(str, SIZES)))).split(",")]
    trees = [int(t) for t in a.trees.split(",")] if a.trees else [None]
    for o in ops:
        if o not in OPS:
            sys.exit(f"unknown op {o}; use {','.join(OPS)}")
    for s in sizes:
        for t in trees:
            if t is not None and (t < 1 or s % t):
                sys.exit(f"pool size {s} is not a multiple of {t} trees")
    conns = [int(c) for c in a.connections.split(",")]
    return [(o, s, r, t, c) for r in range(1, a.reps + 1) for o in ops for s in sizes for t in trees for c in conns]


def write_csvs(run_dir: Path) -> None:
    """wrklat_<op>.csv; a --trees run has a trees column after cluster_size (the pool over all trees)."""
    rows = [json.loads(l) for l in (run_dir / "points.jsonl").read_text().splitlines() if l.strip()]
    for op in OPS:
        sel = sorted((r for r in rows if r.get("ok") and r["op"] == op),
                     key=lambda r: (r["cluster_size"], r.get("trees") or 0, r["connections"], r.get("rep", 1)))
        if not sel:
            continue
        tr = any(r.get("trees") for r in sel)
        with (run_dir / f"wrklat_{op}.csv").open("w") as f:
            f.write("cluster_size," + ("trees," if tr else "") + "connections,rep,avg_ms,stdev_ms,max_ms,"
                    "pct_within_1stdev,requests_per_sec,requests_total,non2xx,load1_before\n")
            for r in sel:
                f.write(f"{r['cluster_size']}," + (f"{r.get('trees')}," if tr else "")
                        + f"{r['connections']},{r.get('rep', 1)},{r['avg_ms']:.6f},{r['stdev_ms']:.6f},"
                        f"{r['max_ms']:.6f},{r['pct_within_1stdev']:.2f},{r['requests_per_sec']:.2f},"
                        f"{r.get('requests_total', '')},{r.get('non2xx', '')},{r['load1_before']:.2f}\n")


def cmd_list(a) -> int:
    for o, s, r, t, c in points(a):
        print(f"{o} size={s} connections={c} rep={r}" + (f" trees={t}" if t else ""))
    return 0


def cmd_run(a) -> int:
    market, scale = image_names()
    if not a.procs:
        a.procs = min(os.cpu_count(), 16 if a.trees else 8)
    if a.trees:
        scale = patched_image("trees")
    if not image_id(scale):
        sys.exit(f"{scale} not found: run `python3 scalability/run.py build` first")
    out = Path(a.out).resolve()
    if a.resume:
        run_dir = Path(a.resume).resolve()
    else:
        run_dir = out / dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_dir.mkdir(parents=True, exist_ok=True)
    pts_file = run_dir / "points.jsonl"
    done = set()
    if pts_file.exists():
        for l in pts_file.read_text().splitlines():
            if l.strip():
                r = json.loads(l)
                if r.get("ok"):
                    done.add((r["op"], r["cluster_size"], r.get("rep", 1), r.get("trees"), r["connections"]))
    host = host_info(scale, market)
    host["started"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    host["args"] = {"ops": a.ops, "sizes": ",".join(map(str, sorted({p[1] for p in points(a)}))), "trees": a.trees,
                    "array": a.array, "procs": a.procs, "connections": a.connections,
                    "duration": a.duration, "reps": a.reps, "point_timeout_s": a.point_timeout}
    host["loadavg_start"] = read_first("/proc/loadavg")
    host["other_lcae_containers_at_start"] = other_lcae_containers()
    (run_dir / "host.json").write_text(json.dumps(host, indent=2) + "\n")
    print(f"[scale] {run_dir}  cpu={host['cpu_model']} x{host['logical_cpus']}  load={host['loadavg_start']}")
    if host["other_lcae_containers_at_start"]:
        print(f"[scale] WARNING: other lcae- containers are running; they compete for CPU: "
              f"{' '.join(host['other_lcae_containers_at_start'])}")
    failed = 0
    for op, size, rep, trees, conns in points(a):
        tl = f" conns={conns}" + (f" trees={trees}" if trees else "")
        if (op, size, rep, trees, conns) in done:
            print(f"[scale] {op:6s} size={size:5d}{tl} rep={rep} done, skipped")
            continue
        name = f"lcae-scale-{secrets.token_hex(4)}"
        load_before = float(read_first("/proc/loadavg").split()[0])
        others = [n for n in other_lcae_containers() if n != name]
        t0 = time.time()
        cmd = ["docker", "run", "--rm", "--name", name, "--network", "none",
               "-e", f"GOMAXPROCS={a.procs}", scale,
               "--op", op, "--size", str(size), "--connections", str(conns), "--duration", a.duration] \
            + (["--trees", str(trees)] if trees else []) \
            + (["--array-tree"] if a.array else [])
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=a.point_timeout)
            line = next((l for l in reversed(r.stdout.splitlines()) if l.startswith("{")), None)
            res = json.loads(line) if line else {"ok": False, "error": f"no result (rc {r.returncode})",
                                                  "stderr_tail": r.stderr[-2000:]}
        except subprocess.TimeoutExpired:
            subprocess.run(["docker", "rm", "-f", name], capture_output=True)
            res = {"ok": False, "error": f"timeout after {a.point_timeout} s"}
        res.update({"op": op, "cluster_size": size, "rep": rep, "connections": conns, "container": name,
                    **({"trees": trees} if trees else {}),
                    **({"array": True} if a.array else {}),
                    "procs": a.procs,
                    "wall_s": round(time.time() - t0, 1), "load1_before": load_before,
                    "load1_after": float(read_first("/proc/loadavg").split()[0]),
                    "other_lcae_containers": others,
                    "finished": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")})
        with pts_file.open("a") as f:
            f.write(json.dumps(res) + "\n")
        if res.get("ok"):
            share = res.get("non2xx_share")
            print(f"[scale] {op:6s} size={size:5d}{tl} rep={rep} rps={res['requests_per_sec']:9.1f} "
                  f"avg={res['avg_ms']:8.3f} ms  non2xx={'?' if share is None else f'{share:.1%}'}  "
                  f"wall {res['wall_s']:.0f} s  load {load_before:.1f}")
        else:
            failed += 1
            print(f"[scale] {op:6s} size={size:5d}{tl} rep={rep} FAILED: {res.get('error')}")
    host["finished"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    host["loadavg_end"] = read_first("/proc/loadavg")
    (run_dir / "host.json").write_text(json.dumps(host, indent=2) + "\n")
    with (run_dir / "sessions.jsonl").open("a") as f:  # one line per run.py invocation (resume adds lines)
        f.write(json.dumps(host) + "\n")
    write_csvs(run_dir)
    print(f"[scale] done: {run_dir} ({failed} failed)")
    return 1 if failed else 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--force", action="store_true")
    for name in ("run", "list"):
        p = sub.add_parser(name)
        p.add_argument("--ops", default=",".join(OPS), help="comma list of buy,sell,cancel")
        p.add_argument("--sizes", default=None,
                       help=f"comma list of pool sizes (default 1,2,4,...,16384; with --trees {TREES_SIZE})")
        p.add_argument("--trees", default=None, metavar="T,...",
                       help="split each pool into this many trees (comma list, e.g. 1,2,4,8); "
                            "uses the parallel-trees market")
        p.add_argument("--no-array", dest="array", action="store_false",
                       help="one object per order book instead of one array per tree")
        p.add_argument("--procs", type=int, default=0, metavar="P",
                       help="threads of the market, GOMAXPROCS (default: 8; 16 with --trees; "
                            "never more than the cores)")
        p.add_argument("--connections", default="80,5", metavar="C,...",
                       help="wrk connections; each point is measured with each of them (default 80,5: "
                            "80 for the highest throughput, 5 for the latency at low load)")
        p.add_argument("--duration", default="5s", help="wrk duration (default 5s)")
        p.add_argument("--reps", type=int, default=1)
        if name == "run":
            p.add_argument("--out", default=str(HERE / "out"), help="results root (default scalability/out)")
            p.add_argument("--resume", default=None, metavar="RUN_DIR", help="add missing points to this run dir")
            p.add_argument("--point-timeout", type=int, default=POINT_TIMEOUT_S,
                           help=f"seconds before a point counts as failed (default {POINT_TIMEOUT_S})")
    a = ap.parse_args()
    return {"build": cmd_build, "run": cmd_run, "list": cmd_list}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())

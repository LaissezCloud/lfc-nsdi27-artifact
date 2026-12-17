#!/usr/bin/env python3
"""Measure one point of the market scalability test inside the container.

Starts the market binary with -scaleTest on a generated pool of N nodes, prepares the
operation (sell: one resting BUY order per node; cancel: ~40,000 resting BUY orders),
drives it with wrk, and prints one JSON line with wrk's numbers, the number of requests
the market answered with a non-2xx status (rejected), the order books in the market and
the orders resting in the test accounts after the run. The market's stdout/stderr are
discarded. The wrk settings come from harness/scripts/eval/scale_common.py, and so does
the layout of the pool.

The pool is one GPU type, G0, and the market has one tree. With --trees T (image
lcae-scale-trees, market with parallel_trees.patch) it is T GPU types of N/T nodes each,
and the market has T trees with a matching loop each; the operations are spread evenly
over the trees.

--array-tree: the market gets -arrayTree (one array of order books per tree).
"""
import argparse
import json
import multiprocessing
import os
import re
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, "/opt/h/scripts/eval")
import scale_common as sc  # noqa: E402

OPS = {"buy": "buylimitNone", "sell": "selllimitBuy", "cancel": "cancelBuy"}


def make_pool(path: Path, trees: int, per_tree: int, price: float) -> None:
    """T types of per_tree nodes each; every type laid out as scale_common.make_cluster_json."""
    nodes = []
    for t in range(trees):
        for i in range(per_tree):
            idx = i + 1
            nodes.append({"name": f"G{t}_{idx:06d}", "type": f"G{t}", "geo": 0,
                          "row": (i // 8) % 4, "rack": (i // 4) % 4, "slot": (i // 2) % 4,
                          "scale_out": (i // 2) % 4, "scale_up": (i // 2) % 4, "socket": (i // 2) % 4,
                          "numa": idx, "price": float(price)})
    path.write_text(json.dumps(nodes))


def count_books(pool: Path) -> dict:
    """Start the market once and read the book counts it prints at start-up."""
    p = subprocess.Popen(["/app", "--scaleTest", "--clustconf", str(pool)],
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    c = {}
    try:
        for line in p.stdout:
            m = re.match(r"^(names|types|type\|so|type\|so\|su|type\|so\|su\|sock|type\|so\|su\|sock\|numa):\s*(\d+)", line)
            if m:
                c[m.group(1)] = int(m.group(2))
            if len(c) == 6 or "MASTER Account Created" in line:
                break
    finally:
        p.kill()
        p.wait()
    c["total"] = sum(c.values())
    return c


def count_orders(acc: str):
    st, body = sc.json_request("GET", f"{sc.BASE_URL}/trade-orders/{acc}")
    return len(json.loads(body)) if st == 200 else None


def order(instr: str, side: str, amount: int, price: float) -> list:
    return [{"Instrument": instr, "locality": "Anywhere", "relTo": "", "side": side, "type": "LIMIT",
             "timeInForce": "GTC", "amount": amount, "price": price}]


def place(job: tuple) -> tuple:
    t, url, payload = job
    st, body = sc.json_request("POST", url, payload)
    if st != 200:
        raise RuntimeError(f"seed tree {t}: {st} {body}")
    return time.time(), t, sc.extract_first_order_id(body)


def seed_trees(trees: int, per_tree: list, url: str, payload_of, log) -> list:
    """Place per_tree[t] orders in tree t with 16 HTTP clients, round robin over the trees; return the ids per tree, oldest first."""
    ts = [t for k in range(max(per_tree)) for t in range(trees) if k < per_tree[t]]
    with multiprocessing.Pool(16) as pool:
        new = pool.map(place, [(t, url, payload_of(t)) for t in ts], chunksize=16)
    ids = [[] for _ in range(trees)]
    for _, t, i in sorted(new):
        ids[t].append(i)
    sc.log_line(log, f"seeded {len(new)} orders over {trees} trees")
    return ids


BUY_TREES_LUA = """\
wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"
local trees = tonumber(os.getenv("PT_TREES"))
local bodies = {}
for t = 0, trees - 1 do
  bodies[t] = string.format('[{"Instrument":"G%d","locality":"Anywhere","relTo":"","side":"BUY","type":"LIMIT","timeInForce":"GTC","amount":1,"price":3.0}]', t)
end
local k = 0
function setup(thread) thread:set("off", math.random(0, trees - 1)) end
function init(args) k = tonumber(wrk.thread:get("off")) or 0 end
request = function()
  local b = bodies[k % trees]; k = k + 1
  return wrk.format(nil, nil, nil, b)
end
"""

SELL_TREES_LUA = """\
wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"
local trees = tonumber(os.getenv("PT_TREES"))
local per = tonumber(os.getenv("PT_PER"))
function setup(thread) thread:set("seed", os.time() * 101) end
function init(args) math.randomseed(wrk.thread:get("seed")) end
request = function()
  local t = math.random(0, trees - 1)
  local id = math.random(1, per)
  local b = string.format('[{"Instrument":"G%d_%06d","locality":"","relTo":"","side":"SELL","type":"LIMIT","timeInForce":"GTC","amount":1,"price":2.0}]', t, id)
  return wrk.format(nil, nil, nil, b)
end
"""


def run_op(a, work: Path, log) -> str:
    """The operation on the running market; returns wrk's output."""
    T, n, N = a.trees or 1, a.size // (a.trees or 1), a.size
    a.extra = {"master_before": None}
    if a.op == "buy":
        p = work / "buy.lua"
        p.write_text(BUY_TREES_LUA)
        return sc.run_wrk_script(lua_path=p, url=sc.AUT_URL, connections=a.connections, duration=a.duration,
                                 threads=sc.wrk_threads_for_buy_anywhere(a.connections),
                                 env_extra={"PT_TREES": str(T)}, logf=log)
    if a.op == "sell":
        ta = sc.ensure_scale_test_app("BENCHBUY", log)
        seed_trees(T, [n] * T, f"{sc.BASE_URL}/trade-orders/{ta}", lambda t: order(f"G{t}", "BUY", 250000, 2.0), log)
        p = work / "sell.lua"
        p.write_text(SELL_TREES_LUA)
        return sc.run_wrk_script(lua_path=p, url=sc.AUT_URL, connections=a.connections, duration=a.duration,
                                 threads=sc.wrk_threads_for_sell_random(a.connections),
                                 env_extra={"PT_TREES": str(T), "PT_PER": str(n)}, logf=log)
    total = max(N, N * max(1, round(40000 / N)))
    per = [total // T + (1 if t < total % T else 0) for t in range(T)]
    ids = seed_trees(T, per, sc.MASTER_URL, lambda t: order(f"G{t}", "BUY", 1, 2.0), log)
    inter = [ids[t][k] for k in range(max(per)) for t in range(T) if k < len(ids[t])]
    a.extra["master_before"] = count_orders("MASTER")
    return sc.run_wrk_cancel_once(lua_path=sc.EXPERIMENTS_DIR / "AUT_cancel_once.lua", ids=inter,
                                  base_url=sc.BASE_URL, base_path="/trade-orders/MASTER/id/",
                                  connections=a.connections, duration=a.duration, logf=log)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--op", choices=sorted(OPS), required=True)
    ap.add_argument("--size", type=int, required=True)
    ap.add_argument("--connections", type=int, default=5)
    ap.add_argument("--duration", default="5s")
    ap.add_argument("--price", type=float, default=2.0)
    ap.add_argument("--trees", type=int, default=0, help="pool of SIZE nodes split into this many trees (lcae-scale-trees)")
    ap.add_argument("--array-tree", action="store_true", help="the market's -arrayTree")
    a = ap.parse_args()
    if a.trees and (a.size % a.trees or a.trees < 1):
        sys.exit("--size must be a multiple of --trees")

    work = Path("/tmp/scale")
    work.mkdir(parents=True, exist_ok=True)
    cluster = work / "cluster.json"
    make_pool(cluster, a.trees or 1, a.size // (a.trees or 1), a.price)
    books = count_books(cluster)
    log = (work / "driver.log").open("w")
    t0 = time.time()
    proc = subprocess.Popen(["/app", "--scaleTest", "--clustconf", str(cluster)]
                            + (["--arrayTree"] if a.array_tree else []),
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True)
    try:
        sc.wait_for_server_ready(proc, log, timeout_s=300.0)
        t_ready = time.time()
        out = run_op(a, work, log)
        t_done = time.time()
        resting = {"AUT": count_orders("AUT"), "MASTER": count_orders("MASTER")}
        m = sc.parse_wrk_metrics(out, cluster_size=a.size, connections=a.connections)
    except Exception as e:  # report and fail the point
        log.flush()
        tail = (work / "driver.log").read_text(errors="replace")[-4000:]
        print(json.dumps({"ok": False, "op": a.op, "cluster_size": a.size, "error": repr(e),
                          "driver_log_tail": tail}), flush=True)
        return 1
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
    # wrk's full output (the cancel runner returns only two lines of it) is in the driver log
    log.flush()
    blocks = re.findall(r"===== (wrk stdout(?:\+stderr)?) =====\n(.*?)\n[^\n]*===== end \1 =====",
                        (work / "driver.log").read_text(errors="replace"), re.S)
    full = blocks[-1][1] if blocks else out
    total = re.search(r"(\d+) requests in", full)
    non2xx = re.search(r"Non-2xx or 3xx responses: (\d+)", full)
    total = int(total.group(1)) if total else None
    non2xx = int(non2xx.group(1)) if non2xx else 0
    wrk_text = "\n".join(l for l in full.splitlines() if l.strip())
    pool = {**({"trees": a.trees} if a.trees else {}), "books": books, "resting_after": resting, **a.extra}
    print(json.dumps({
        "ok": True, "op": a.op, "scenario": OPS[a.op], "cluster_size": a.size,
        "connections": a.connections, "duration": a.duration,
        "avg_ms": m.avg_ms, "stdev_ms": m.stdev_ms, "max_ms": m.max_ms,
        "pct_within_1stdev": m.pct_within_1stdev, "requests_per_sec": m.requests_per_sec,
        "requests_total": total, "non2xx": non2xx,
        "non2xx_share": round(non2xx / total, 4) if total else None,
        "startup_s": round(t_ready - t0, 3), "prepare_and_wrk_s": round(t_done - t_ready, 3),
        "wrk_output": wrk_text,
        "container_nproc": os.cpu_count(),
        **pool,
    }), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

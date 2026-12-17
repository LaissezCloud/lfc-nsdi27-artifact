#!/usr/bin/env python3
"""Turn one power_steering unit result into gnuplot data and a text summary.

  python3 summarize.py UNIT_DIR OUT_PREFIX [CACHE_DIR]

Reads UNIT_DIR/{unit.json, logs/*.log (or *.log.gz), per_app/*.csv, per_app_reconfig/*.csv, stats.csv, price.csv}.
Writes
  OUT_PREFIX.dat   gnuplot blocks: 0 row power, 1 operator price per row, 2 holdings, 3 reconfiguration,
                   4 nodes held per row (step series), 5 operator price per node (heat map segments),
                   6 a tenant's moves from one node to the next
  OUT_PREFIX.txt   settings, trace check, node-ticks per row by period, moves, stats.csv rows
  OUT_PREFIX.json  the same numbers for compare.py

Time t is wall-clock seconds since the market's first price snapshot (price.csv ts).

Row price = the operator's own price for the row's nodes: every price cloud-madcim posts is a
replace of its order on an exact node, logged by the exchange as
"MREPLACE start ... instrument=H100_xxxx root_side=SELL|BUY ... req_price=P" (SELL = ask of a free
node, BUY = the standing floor bid on a held node, which is the rent its holder pays when nobody
else bids). Tenants never replace orders on exact nodes, so these lines are the operator's alone.

Row power = measured_power_util of the row's PDU (cloud-madcim: file (rack + 4*row) mod 55 in
googpower.go order), at trace second offset + rate * (t - c). The wall offset c of cloud-madcim's
tick 0 is not logged; it is fitted so that the logged operator prices above the floor equal
floor + scale * (util - ref). The fit and the number of matching prices are printed.
"""
import bisect
import csv
import datetime as dt
import gzip
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
NODES = [f"H100_{i:04d}" for i in range(1, 9)]
FLOOR = 0.5
TICKS_PER_S = 10  # LFC_SIM_TICK_MS = 100
MOVE_WINDOW_S = 60  # a new node within this time of releasing one (or vice versa) is a move
GAP = 0.5  # "clearly more expensive": price difference between rows

MREPLACE = re.compile(r"^(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d) \[TRACE\] MREPLACE start .*?instrument=(H100_\d{4}) "
                      r"root_side=(\w+) .*?req_price=([0-9.]+)")


def pdu_files():
    sys.path.insert(0, str(ROOT / "traces"))
    import fetch  # noqa: E402  (file order = cloud-madcim's DefaultPowerCSVURLs)
    return [f for f, _ in fetch.POWER]


def tenant_of(path: Path) -> str:
    return path.stem.split("_", 1)[1]  # <ns>_batch-app_<i>.csv -> batch-app_<i>


def load_trace(path: Path):
    rows = sorted((int(r["time"]), float(r["measured_power_util"])) for r in csv.DictReader(gzip.open(path, "rt")))
    return [t for t, _ in rows], [u for _, u in rows]


def first_after(times, utils, now_s: float) -> float:  # googpower.go FirstAfter, in seconds
    i = bisect.bisect_right(times, int(now_s * 1e6) % times[-1])
    return utils[min(i, len(utils) - 1)]


def links(holds):
    """A tenant's move from one node to another: from the end of a holding to the start of the
    tenant's next holding (started no earlier than 0.5 s before that end) on another node. Each
    holding is the target of at most one move, so a tenant on two nodes draws two lines; a
    holding is not linked away from a node the tenant takes back within 5 s of its next start."""
    out, used = [], set()
    for ten in sorted({h[0] for h in holds}):
        hs = sorted((h for h in holds if h[0] == ten), key=lambda h: (h[2], h[1]))
        for h1 in sorted(hs, key=lambda h: (h[3], h[1])):
            nxt = [h for h in hs if h[2] >= h1[3] - 0.5 and h is not h1 and id(h) not in used]
            if not nxt:
                continue
            first = min(h[2] for h in nxt)  # a node taken back within 5 s of the first new one counts as kept
            h2 = min(nxt, key=lambda h: (h[1] != h1[1] or h[2] > first + 5, h[2]))
            used.add(id(h2))
            if h2[1] != h1[1]:
                out.append((ten, h1[1], h1[3], h2[1], h2[2]))
    return out


def main() -> int:
    unit, prefix = Path(sys.argv[1]), sys.argv[2]
    cache = Path(sys.argv[3]) if len(sys.argv) > 3 else ROOT / "traces/cache/madcim/powerdata_2019"
    if not cache.is_dir():
        sys.exit(f"summarize.py: the power traces are missing ({cache}); run `python3 traces/fetch.py` "
                 "(`./lc build` runs it too)")
    cfg = json.loads((unit / "unit.json").read_text())["config"]
    env = cfg["env"]
    offset = float(env.get("MADCIM_POWER_START_OFFSET_SECONDS", 0))
    rate = float(env.get("MADCIM_POWER_PLAYBACK_RATE", 1))
    scale = float(env.get("MADCIM_POWER_PRICE_SCALE", 0))
    ref = float(env.get("MADCIM_POWER_UTIL_REF", 0))
    cluster = json.loads((ROOT / cfg["cluster"]).read_text())
    files = pdu_files()
    node_pdu = {n["name"]: files[(n["rack"] + 4 * n["row"]) % len(files)] for n in cluster}
    node_row = {n["name"]: n["row"] for n in cluster}
    rows = sorted(set(node_row.values()))
    row_nodes = {r: [n for n in NODES if node_row[n] == r] for r in rows}
    row_pdu = {r: node_pdu[row_nodes[r][0]] for r in rows}
    assert all(node_pdu[n] == row_pdu[r] for r in rows for n in row_nodes[r])

    # fcfs has no order book (no price.csv): its time origin is the first utilisation snapshot, taken
    # at the same moment as the first price snapshot in the market arms
    snap = unit / "price.csv" if (unit / "price.csv").is_file() else unit / "util.csv"
    prices = [(int(r["ts"]), r.get("node"), float(r.get("best_bid") or 0)) for r in csv.DictReader(snap.open())]
    t0 = min(t for t, _, _ in prices)

    # operator prices from the exchange log (UTC timestamps, 1 s resolution)
    op = []
    # logs/<unit>.log, or logs/<unit>.log.gz as in updated/ (compressed copy of the same log)
    logs = sorted((unit / "logs").glob("*.log")) + sorted((unit / "logs").glob("*.log.gz"))
    logs = [p for p in logs if not p.name.startswith("setup.log")]
    if not logs:
        sys.exit(f"{unit}: no logs/<unit>.log or .log.gz: the operator's prices are read from it")
    for log in logs:
        for line in (gzip.open(log, "rt", errors="replace") if log.suffix == ".gz" else log.open(errors="replace")):
            m = MREPLACE.match(line)
            if m:
                ts = dt.datetime.strptime(m.group(1), "%Y/%m/%d %H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp()
                op.append((ts - t0, m.group(2), m.group(3), float(m.group(4))))
    op.sort()

    tenants = sorted({tenant_of(p) for p in (unit / "per_app").glob("*.csv")},
                     key=lambda s: (s.split("_")[0], int(s.rsplit("_", 1)[1])))
    tid = {t: i + 1 for i, t in enumerate(tenants)}

    def spans(folder):
        out = []
        for p in sorted((unit / folder).glob("*.csv")):
            for r in csv.DictReader(p.open()):
                out.append((tenant_of(p), r["label"], int(r["xlow"]) / 1000 - t0, int(r["xhigh"]) / 1000 - t0))
        return sorted(out, key=lambda x: x[2])

    holds, reconf = spans("per_app"), spans("per_app_reconfig")
    # the per-app CSV splits one holding into segments (e.g. at a reconfiguration); a node held on
    # without a gap is one holding, not a release and re-acquisition
    merged = []
    for h in holds:
        prev = next((m for m in reversed(merged) if m[0] == h[0] and m[1] == h[1]), None)
        if prev is not None and h[2] - prev[3] < 0.5:
            merged[merged.index(prev)] = (prev[0], prev[1], prev[2], max(prev[3], h[3]))
        else:
            merged.append(h)
    holds = merged
    t_end = max([t - t0 for t, _, _ in prices] + [b for *_, b in holds] + [t for t, *_ in op] + [0])

    # trace and fit of cloud-madcim's tick-0 wall offset c
    traces = {r: load_trace(cache / row_pdu[r]) for r in rows}

    def util(r, t, c):
        return first_after(*traces[r], offset + rate * (t - c))

    def model_price(u):
        return FLOOR + scale * max(0.0, u - ref)

    above = [(t, n, p) for t, n, _, p in op if p > FLOOR + 1e-6]
    fit = (0, 0.0)
    if scale > 0 and above:
        for ci in range(-600, 601):
            c = ci / 10
            ok = sum(1 for t, n, p in above
                     if any(abs(model_price(util(node_row[n], t + d, c)) - p) < 0.006 for d in (-1, 0, 1)))
            if ok > fit[0]:
                fit = (ok, c)
    c = fit[1]
    if scale == 0 and op:  # no power price: align as in a power arm (first operator replace ~ tick 1)
        c = op[0][0] - 1.0

    # time grid: 1 s
    grid = [float(s) for s in range(0, int(t_end) + 2)]

    def op_price(r, t):  # last operator price posted for any node of the row up to t
        last = None
        for tt, n, _, p in op:
            if tt > t:
                break
            if node_row[n] == r:
                last = p
        return last

    def held_in(r, t):
        return sum(1 for _, n, a, b in holds if node_row[n] == r and a <= t < b)

    series = []
    for t in grid:
        series.append({"t": t, **{f"u{r}": util(r, t, c) for r in rows},
                       **{f"p{r}": op_price(r, t) for r in rows}, **{f"n{r}": held_in(r, t) for r in rows}})

    # node-ticks per row, split by which row the operator prices higher (by >= GAP)
    hot_rows = {}
    for s in series:
        p = {r: s[f"p{r}"] for r in rows}
        if None in p.values():
            k = "unpriced"
        else:
            hi = max(rows, key=lambda r: p[r])
            lo = min(rows, key=lambda r: p[r])
            k = f"row {hi} >= row {lo} + {GAP}" if p[hi] - p[lo] >= GAP else f"within {GAP}"
        d = hot_rows.setdefault(k, {"seconds": 0, **{f"row {r}": 0 for r in rows}})
        d["seconds"] += 1
        for r in rows:
            d[f"row {r}"] += s[f"n{r}"] * TICKS_PER_S

    # the same split by the price the power rule of experiment.json WOULD set from the trace, in every
    # arm (nopower and fcfs included): node-ticks in the row the power price makes dearer
    xenv = json.loads((Path(__file__).resolve().parent / "experiment.json").read_text()).get("env", {})
    w_scale, w_ref = float(xenv["MADCIM_POWER_PRICE_SCALE"]), float(xenv["MADCIM_POWER_UTIL_REF"])
    by_power = {}
    for s in series:
        p = {r: FLOOR + w_scale * max(0.0, s[f"u{r}"] - w_ref) for r in rows}
        hi = max(rows, key=lambda r: p[r])
        lo = min(rows, key=lambda r: p[r])
        k = f"row {hi} >= row {lo} + {GAP}" if p[hi] - p[lo] >= GAP else f"within {GAP}"
        d = by_power.setdefault(k, {"seconds": 0, **{f"row {r}": 0 for r in rows}})
        d["seconds"] += 1
        for r in rows:
            d[f"row {r}"] += s[f"n{r}"] * TICKS_PER_S

    # moves: after releasing a node in row X, the tenant's next new node is in row Y != X (a direct swap
    # or a pause and return; gap = time without that node). Re-acquisitions in the same row are counted
    # apart (churn). The last release of a tenant (end of its run) is not a move.
    moves, churn = [], {}
    for ten in tenants:
        hs = sorted(((n, a, b) for tt, n, a, b in holds if tt == ten), key=lambda h: h[1])
        for n1, a1, b1 in hs:
            nxt = [h for h in hs if h[1] > a1 and h[1] >= b1 - MOVE_WINDOW_S and h[0] != n1 or
                   (h[0] == n1 and h[1] >= b1)]
            nxt = [h for h in nxt if h[1] > a1]
            if not nxt:
                continue
            n2, a2, b2 = min(nxt, key=lambda h: h[1])
            if node_row[n2] == node_row[n1]:
                churn[ten] = churn.get(ten, 0) + 1
                continue
            moves.append({"tenant": ten, "from": n1, "from_row": node_row[n1], "to": n2,
                          "to_row": node_row[n2], "released": round(b1, 1), "acquired": round(a2, 1),
                          "gap_s": round(max(0.0, a2 - b1), 1),
                          "price_from": op_price(node_row[n1], b1), "price_to": op_price(node_row[n2], a2),
                          "price_from_at_acquire": op_price(node_row[n1], a2)})

    stats = list(csv.DictReader((unit / "stats.csv").open()))
    with open(prefix + ".dat", "w") as f:
        f.write(f"# power_steering {cfg['id']}; t = s since first price snapshot (epoch {t0}); tick-0 offset c={c}\n")
        f.write(f"# trace_rate {rate:g}   (trace seconds per wall second)\n")
        f.write("# pdu_labels " + " ".join(f"[{NODES.index(row_nodes[r][0]) + 1}:{NODES.index(row_nodes[r][-1]) + 1}]"
                                           for r in rows) + "   (nodes of each row, in the column order of index 0)\n")
        for ten in tenants:
            f.write(f"# legend {tid[ten]} {ten}\n")
        f.write("# index 0: t " + " ".join(f"util_row{r}" for r in rows) + "\n")
        for s in series:
            f.write(f"{s['t']:.0f} " + " ".join(f"{s[f'u{r}']:.3f}" for r in rows) + "\n")
        f.write("\n\n# index 1: t " + " ".join(f"price_row{r}" for r in rows) + " (operator price, $/node/tick)\n")
        for s in series:
            if all(s[f"p{r}"] is not None for r in rows):
                f.write(f"{s['t']:.0f} " + " ".join(f"{s[f'p{r}']:.3f}" for r in rows) + "\n")
        if not any(all(s[f"p{r}"] is not None for r in rows) for s in series):
            f.write("-1 " + " ".join("NaN" for r in rows) + "\n")  # no operator price (fcfs): keeps the block count
        f.write("\n\n# index 2: node y t_start t_end tenant_id tenant\n")
        for ten, n, a, b in holds:
            f.write(f"{n} {NODES.index(n) + 1} {a:.3f} {b:.3f} {tid[ten]} {ten}\n")
        if not holds:
            f.write("none 0 0 0 1 none\n")
        f.write("\n\n# index 3: node y t_start t_end tenant_id (reconfiguration)\n")
        for ten, n, a, b in reconf:
            f.write(f"{n} {NODES.index(n) + 1} {a:.3f} {b:.3f} {tid[ten]}\n")
        if not reconf:
            f.write("none 0 0 0 0\n")
        f.write("\n\n# index 4: t " + " ".join(f"nodes_row{r}" for r in rows) + "\n")
        for s in series:
            f.write(f"{s['t']:.0f} " + " ".join(str(s[f"n{r}"]) for r in rows) + "\n")
        f.write("\n\n# index 5: node y t_start t_end price   (operator price on the node, from one posting to the next)\n")
        nheat = 0
        for y, n in enumerate(NODES, 1):
            pts = {}
            for t, nn, _, p in op:
                if nn == n:
                    pts[t] = p  # several postings in one logged second: the last one
            pts = sorted(pts.items())
            for (a, p), (b, _) in zip(pts, pts[1:] + [(t_end, None)]):
                if b > a:
                    f.write(f"{n} {y} {a:.3f} {b:.3f} {p:.3f}\n")
                    nheat += 1
        if not nheat:
            f.write("none 0 0 0 NaN\n")
        f.write("\n\n# index 6: tenant_id t y   (a move: from the end of one holding to the start of the next)\n")
        lk = links(holds)
        for ten, n1, b1, n2, a2 in lk:
            f.write(f"{tid[ten]} {b1:.3f} {NODES.index(n1) + 1}\n{tid[ten]} {a2:.3f} {NODES.index(n2) + 1}\n\n")
        if not lk:
            f.write("1 -1 -1\n")  # no move: one point off the plot, so that gnuplot has a valid block

    out = {"unit": cfg["id"], "cluster": cfg["cluster"], "row_pdu": {str(r): row_pdu[r] for r in rows},
           "settings": {"offset_s": offset, "rate": rate, "scale": scale, "ref": ref},
           "trace_fit": {"tick0_offset_s": c, "matched": fit[0], "operator_prices_above_floor": len(above)},
           "node_ticks_by_period": hot_rows, "node_ticks_by_power_period": by_power, "moves": moves, "same_row_reacquisitions": churn,
           "holdings": [{"tenant": t, "node": n, "row": node_row[n], "from": round(a, 1), "to": round(b, 1)}
                        for t, n, a, b in holds],
           "stats": stats}
    (Path(prefix + ".json")).write_text(json.dumps(out, indent=1) + "\n")
    with open(prefix + ".txt", "w") as f:
        f.write(f"unit {cfg['id']} (cluster {cfg['cluster']}); times in s since first price snapshot\n")
        f.write(f"  rows: " + ", ".join(f"row {r} = {row_pdu[r]} ({row_nodes[r][0]}-{row_nodes[r][-1][-4:]})" for r in rows) + "\n")
        f.write(f"  price = {FLOOR} + {scale} x max(0, util - {ref}); trace s = {offset:.0f} + {rate:g} x (t - c)\n")
        if scale > 0:
            f.write(f"  trace check: {fit[0]}/{len(above)} operator prices above the floor equal the model at "
                    f"c = {c:.1f} s (+-1 s)\n")
        for r in rows:
            ps = [p for _, n, _, p in op if node_row[n] == r]
            if ps:
                f.write(f"  row {r} operator price: min {min(ps):.3f} max {max(ps):.3f} ({len(ps)} changes)\n")
        f.write("  node-ticks per row, by which row the operator priced higher:\n")
        for k, d in sorted(hot_rows.items()):
            f.write(f"    {k:24s} {d['seconds']:5d} s: " + ", ".join(f"row {r} {d[f'row {r}']}" for r in rows) + "\n")
        for ten, n, a, b in holds:
            f.write(f"  {ten} held {n} (row {node_row[n]}) from {a:.1f} to {b:.1f} s\n")
        f.write(f"  row changes (next node in another row, direct or after a pause): {len(moves)}\n")
        for m in moves:
            f.write(f"    {m['tenant']}: {m['from']} (row {m['from_row']}) released {m['released']} s at "
                    f"{m['price_from']} -> {m['to']} (row {m['to_row']}) acquired {m['acquired']} s at {m['price_to']} "
                    f"(row {m['from_row']} then {m['price_from_at_acquire']}; gap {m['gap_s']} s)\n")
        f.write(f"  same-row re-acquisitions: {churn or 0}\n")
        f.write("  stats.csv:\n")
        for line in (unit / "stats.csv").read_text().splitlines():
            f.write("    " + line + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

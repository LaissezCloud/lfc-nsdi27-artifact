#!/usr/bin/env python3
"""Turn one price_response unit result into gnuplot data and a short text summary.

  python3 summarize.py UNIT_DIR OUT_PREFIX

Reads UNIT_DIR/{price.csv, per_app/*.csv, per_app_reconfig/*.csv, stats.csv} and writes
  OUT_PREFIX.dat   gnuplot blocks (index 0: prices, 1: holdings, 2: reconfiguration,
                   3: price heat map segments, 4: a tenant's moves from one node to the next)
  OUT_PREFIX.txt   per-tenant placements, prices seen, stats.csv rows
Time is wall-clock seconds since the market's first price snapshot (price.csv ts).
Prices are what the market logs per node after every order (shared.PrintUtilization: the best
ask when it is above the best bid, else the best bid), in $ per node per tick.
"""
import csv
import sys
from pathlib import Path

NODES = ["A100_0001", "A100_0002", "H100_0001", "H100_0002"]  # y = 1..4


def tenant_of(path: Path) -> str:
    # <ns>_batch-app_<i>.csv -> batch-app_<i>
    return path.stem.split("_", 1)[1]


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
    prices = [(int(r["ts"]), r["node"], float(r["best_bid"])) for r in csv.DictReader((unit / "price.csv").open())]
    t0 = min(t for t, _, _ in prices)
    tenants = sorted({tenant_of(p) for p in (unit / "per_app").glob("*.csv")},
                     key=lambda s: (s.split("_")[0] != "batch-app", s.split("_")[0], int(s.rsplit("_", 1)[1])))
    tid = {t: i + 1 for i, t in enumerate(tenants)}

    def spans(folder):
        out = []
        for p in sorted((unit / folder).glob("*.csv")):
            for r in csv.DictReader(p.open()):
                out.append((tenant_of(p), r["label"], int(r["xlow"]) / 1000 - t0, int(r["xhigh"]) / 1000 - t0))
        return out

    holds, reconf = spans("per_app"), spans("per_app_reconfig")
    t_end = max([t - t0 for t, _, _ in prices] + [b for *_, b in holds])
    with open(prefix + ".dat", "w") as f:
        f.write(f"# price_response timeline of {unit.name}; t = s since first price snapshot (epoch {t0})\n")
        for ten in tenants:  # legend name per tenant id, as in the paper ("Batch App")
            kind = ten.rsplit("_", 1)[0]
            name = kind.replace("-", " ").title()
            if sum(1 for t in tenants if t.rsplit("_", 1)[0] == kind) > 1:
                name += " " + ten.rsplit("_", 1)[1]
            f.write(f"# legend {tid[ten]} {name}\n")
        f.write("# index 0: P node y t price   (step series per node, $ per node per tick)\n")
        for y, n in enumerate(NODES, 1):
            pts = sorted((t - t0, p) for t, node, p in prices if node == n)
            for t, p in pts:
                f.write(f"P {n} {y} {t} {p:.3f}\n")
            if pts:
                f.write(f"P {n} {y} {t_end:.2f} {pts[-1][1]:.3f}\n")
            f.write("\n")
        f.write("\n# index 1: node y t_start t_end tenant_id tenant\n")
        for ten, n, a, b in holds:
            f.write(f"{n} {NODES.index(n) + 1} {a:.3f} {b:.3f} {tid[ten]} {ten}\n")
        f.write("\n\n# index 2: node y t_start t_end tenant_id (reconfiguration)\n")
        for ten, n, a, b in reconf:
            f.write(f"{n} {NODES.index(n) + 1} {a:.3f} {b:.3f} {tid[ten]}\n")
        if not reconf:
            f.write("none 0 0 0 0\n")
        f.write("\n\n# index 3: node y t_start t_end price   (heat map: price from one snapshot to the next)\n")
        for y, n in enumerate(NODES, 1):
            pts = sorted((t - t0, p) for t, node, p in prices if node == n)
            for (a, p), (b, _) in zip(pts, pts[1:] + [(t_end, None)]):
                if b > a:
                    f.write(f"{n} {y} {a:.3f} {b:.3f} {p:.3f}\n")
        f.write("\n\n# index 4: tenant_id t y   (a move: from the end of one holding to the start of the next)\n")
        lk = links(holds)
        for ten, n1, b1, n2, a2 in lk:
            f.write(f"{tid[ten]} {b1:.3f} {NODES.index(n1) + 1}\n{tid[ten]} {a2:.3f} {NODES.index(n2) + 1}\n\n")
        if not lk:
            f.write("1 -1 -1\n")  # no move: one point off the plot, so that gnuplot has a valid block
    with open(prefix + ".txt", "w") as f:
        f.write(f"unit {unit.name}: {len(tenants)} tenant(s); times in s since first price snapshot\n")
        for n in NODES:
            ps = [p for _, node, p in prices if node == n]
            f.write(f"  {n}: price min {min(ps):.3f} max {max(ps):.3f} ($/node/tick)\n")
        for ten, n, a, b in holds:
            f.write(f"  {ten} held {n} from {a:.1f} to {b:.1f} s\n")
        used = {n.split('_')[0] for _, n, _, _ in holds}
        f.write(f"  GPU types used by any tenant: {', '.join(sorted(used))}\n")
        f.write("  stats.csv:\n")
        for line in (unit / "stats.csv").read_text().splitlines():
            f.write("    " + line + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

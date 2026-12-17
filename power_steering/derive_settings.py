#!/usr/bin/env python3
"""Derive the power_steering price map and trace window from the Google PowerData 2019 files.

  python3 power_steering/derive_settings.py [--cache traces/cache/madcim/powerdata_2019] [--rate 10]

Everything printed here is computed from the trace files and three stated anchors; no run
result enters it. The numbers in experiment.json were set from this output.

Price map (cloud-madcim, MADCIM_POWER_UTIL_REF + MADCIM_POWER_PRICE_SCALE):
    price(row) = floor + scale * max(0, util(row) - ref)        $ per H100 per tick
Anchors:
  - floor 0.5: the operator's standing floor (today's spot price, cloud-madcim default);
  - a row at the fleet's MEDIAN measured power costs the on-demand LIST, 1.43
    (the price every tenant budget is anchored on: budget = 1.3 x solo cost at list);
  - a row at the fleet's 95th-PERCENTILE power costs 2 x list: clearly more than any tenant
    budgets per node-tick (1.3 x list), so a tenant must decide whether the node is worth it.
  Two anchors fix scale and ref. Fleet = every good sample of all 55 PDU files of the month.

Trace window (MADCIM_POWER_START_OFFSET_SECONDS):
  Rows 7 and 10 of the cluster read PDUs cellf_pdu17 and cella_pdu6 (cloud-madcim maps
  (rack + 4*row) mod 55). Rule: the first sample
  i of the month where, under the map above, one row is no more expensive than the other for
  the PRE=4 samples up to i, and at least GAP=0.5 (a third of list) more expensive for each of
  the POST=8 samples after i. The replay starts PREROLL wall seconds before that row's price
  starts to move, so tenants arrive and start work while the rows are as they were before.
"""
import argparse
import csv
import gzip
import statistics
from pathlib import Path

FLOOR, LIST = 0.5, 1.43
HOT_MULT = 2.0
PRE, POST, GAP = 4, 8, 0.5
PREROLL_WALL_S = 90
ROW_PDU = {"row 7": "cellf_pdu17", "row 10": "cella_pdu6"}


def load(path):
    rows = []
    with gzip.open(path, "rt") as f:
        for r in csv.DictReader(f):
            rows.append((int(r["time"]) // 1_000_000, float(r["measured_power_util"]),
                         r["bad_measurement_data"] == "false"))
    rows.sort()
    return rows


def main() -> int:
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", type=Path, default=here.parent / "traces/cache/madcim/powerdata_2019")
    ap.add_argument("--rate", type=float, default=10.0, help="MADCIM_POWER_PLAYBACK_RATE (trace s per wall s)")
    a = ap.parse_args()

    fleet = []
    for p in sorted(a.cache.glob("*.csv.gz")):
        fleet += [u for _, u, ok in load(p) if ok]
    med = statistics.median(fleet)
    p95 = statistics.quantiles(fleet, n=100)[94]
    scale = (HOT_MULT * LIST - LIST) / (p95 - med)
    ref = med - (LIST - FLOOR) / scale
    scale_r, ref_r = round(scale, 1), round(ref, 3)
    price = lambda u: FLOOR + scale_r * max(0.0, u - ref_r)
    print(f"fleet: {len(fleet)} samples of {len(list(a.cache.glob('*.csv.gz')))} PDUs; "
          f"median {med:.4f}, p95 {p95:.4f}")
    print(f"MADCIM_POWER_PRICE_SCALE = {scale_r}   (exact {scale:.3f})")
    print(f"MADCIM_POWER_UTIL_REF    = {ref_r}   (exact {ref:.4f})")
    print(f"  check: median -> {price(med):.3f} (list {LIST}), p95 -> {price(p95):.3f} (2 x list {2*LIST:.2f})")

    r7, r10 = (load(a.cache / f"{ROW_PDU[k]}.csv.gz") for k in ("row 7", "row 10"))
    assert [t for t, *_ in r7] == [t for t, *_ in r10]
    T = [t for t, *_ in r7]
    found = None
    for i in range(PRE, len(T) - POST - 1):
        for hot, X, Y in (("row 7", r7, r10), ("row 10", r10, r7)):
            before = all(price(X[j][1]) <= price(Y[j][1]) for j in range(i - PRE, i + 1))
            after = all(price(X[j][1]) - price(Y[j][1]) >= GAP for j in range(i + 1, i + 1 + POST))
            if before and after:
                found = (i, hot, X, Y)
                break
        if found:
            break
    if not found:
        print("no window satisfies the rule")
        return 1
    i, hot, X, Y = found
    # first sample (at or before i) at which the hot row's price leaves its pre-jump level
    j = i
    while j > 0 and price(X[j - 1][1]) > price(X[i - PRE][1]) + 1e-9:
        j -= 1
    # cloud-madcim reads the FIRST sample with time > trace time, so sample j is in force
    # from T[j] - 300 s on.
    visible = T[j] - 300
    offset = int(visible - PREROLL_WALL_S * a.rate)
    print(f"window: sample {i} (trace t={T[i]} s, day {(T[i]-600)/86400:.2f}); {hot} heats; "
          f"its price starts to move with sample t={T[j]} s, in force from trace t={visible} s")
    print(f"MADCIM_POWER_START_OFFSET_SECONDS = {offset}   (= {visible} - {PREROLL_WALL_S} s x rate {a.rate:g})")
    print(f"\nprice timeline at rate {a.rate:g} (wall s since cloud-madcim start; a sample lasts "
          f"{300/a.rate:.0f} s = {3000/a.rate:.0f} tenant ticks):")
    print("  wall_s   trace_t   util7  util10  price7  price10")
    k0 = next(k for k in range(len(T)) if T[k] > offset)
    for k in range(k0, min(k0 + 30, len(T))):
        start = max(0.0, (T[k] - 300 - offset) / a.rate)
        print(f"  {start:6.0f}  {T[k]:8d}  {r7[k][1]:.3f}  {r10[k][1]:.3f}   {price(r7[k][1]):.2f}    {price(r10[k][1]):.2f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

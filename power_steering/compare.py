#!/usr/bin/env python3
"""Compare the power_steering arms (summarize.py JSON files).

  python3 compare.py power_steering_power.json power_steering_nopower.json power_steering_swapped.json

Per arm: which PDU each row reads, node-ticks per row while one row is priced >= 0.5 above the other
(and the share of node-ticks in the pricier row), the moves between rows and whether each went to the
cheaper row, and per-tenant work / goal / spend from stats.csv.
"""
import json
import sys
from pathlib import Path


def main() -> int:
    for f in sys.argv[1:]:
        d = json.loads(Path(f).read_text())
        arm = d["unit"].split("/")[0]
        print(f"== {arm}: rows " + ", ".join(f"{r} <- {p}" for r, p in d["row_pdu"].items())
              + f"; scale {d['settings']['scale']}, ref {d['settings']['ref']}")
        if d["settings"]["scale"] > 0:
            tf = d["trace_fit"]
            print(f"   trace check: {tf['matched']}/{tf['operator_prices_above_floor']} operator prices above the floor "
                  f"match the trace (tick-0 offset {tf['tick0_offset_s']} s)")
        for k, v in sorted(d["node_ticks_by_period"].items()):
            rows = {kk: vv for kk, vv in v.items() if kk.startswith("row ")}
            line = f"   {k:24s} {v['seconds']:4d} s  " + "  ".join(f"{kk}: {vv:5d} node-ticks" for kk, vv in rows.items())
            if ">=" in k:
                hot = k.split(">=")[0].strip()
                tot = sum(rows.values())
                line += f"  -> in the pricier {hot}: {rows[hot]}/{tot}" + (f" = {rows[hot]/tot:.0%}" if tot else "")
            print(line)
        mv = d["moves"]
        cheaper = sum(1 for m in mv if m["price_to"] is not None and m["price_from_at_acquire"] is not None
                      and m["price_to"] < m["price_from_at_acquire"])
        print(f"   row changes: {len(mv)} ({cheaper} into the row that was cheaper when the tenant came back); "
              f"same-row re-acquisitions: {d.get('same_row_reacquisitions') or 0}")
        for m in mv:
            print(f"     {m['tenant']}: left row {m['from_row']} at {m['released']} s ({m['price_from']}), "
                  f"in row {m['to_row']} at {m['acquired']} s ({m['price_to']} vs row {m['from_row']} "
                  f"{m['price_from_at_acquire']})")
        for s in d["stats"]:
            print(f"   {s['app']}_{s['app_id']}: work {float(s['work_done']):.0f}, goal {float(s['goal_attainment']):.3f}, "
                  f"spend {float(s['total_spend']):.0f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

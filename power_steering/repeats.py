#!/usr/bin/env python3
"""Table over the repeats of each power_steering arm, and the repeat to plot.

  python3 repeats.py ARM=a.json,b.json,c.json [ARM=...]

Share in the dearer row: node-ticks held in the row the power price rule
(experiment.json) puts >= 0.5 above the other, over all node-ticks held while
one row is (both directions). The rule is applied to the trace in every arm,
so nopower and fcfs are measured on the same periods as power. The plotted
repeat is fixed beforehand by a rule: the one with the median share (lower
median for an even count; ties broken by repeat order). Prints per repeat the
share, row changes and each tenant's spend and goal attainment; the last line,
"plot ARM FILE", names the chosen summary per arm.
"""
import json
import sys
from pathlib import Path


def dearer_share(d):
    held = dear = 0
    for k, v in d["node_ticks_by_power_period"].items():
        if ">=" not in k:
            continue
        hot = k.split(">=")[0].strip()
        rows = {kk: vv for kk, vv in v.items() if kk.startswith("row ")}
        held += sum(rows.values())
        dear += rows[hot]
    return dear / held if held else None


def main() -> int:
    picks = []
    for arg in sys.argv[1:]:
        arm, files = arg.split("=", 1)
        rows = []
        for i, f in enumerate(files.split(","), 1):
            d = json.loads(Path(f).read_text())
            rows.append((i, f, dearer_share(d), d))
        print(f"== {arm} ({len(rows)} repeat{'s' if len(rows) != 1 else ''})")
        for i, f, sh, d in rows:
            ten = "  ".join(f"{s['app']}_{s['app_id']}: spend {float(s['total_spend']):.0f} goal {float(s['goal_attainment']):.3f}"
                            for s in sorted(d["stats"], key=lambda s: (s["app"], s["app_id"])))
            shs = "n/a" if sh is None else f"{sh:.0%}"
            print(f"   r{i}: dearer-row share {shs:>4}  row changes {len(d['moves']):2d}  {ten}")
        ranked = sorted((r for r in rows if r[2] is not None), key=lambda r: (r[2], r[0]))
        pick = ranked[(len(ranked) - 1) // 2] if ranked else rows[0]
        picks.append((arm, pick[1]))
        print(f"   plotted: r{pick[0]} (median dearer-row share)" if ranked else "   plotted: r1 (no priced period)")
    for arm, f in picks:
        print(f"plot {arm} {f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

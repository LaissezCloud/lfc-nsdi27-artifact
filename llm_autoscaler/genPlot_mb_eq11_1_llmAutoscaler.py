#!/usr/bin/env python3
"""Data for mb_eq11_1: stacked price-heatmap traces, one per thinking level.

Each panel is one run of the same colocated LFC scenario (batch-app and
train-app handwritten, infer driven by Qwen3-4B) at a different thinking level.
Panels show, over one time window (seconds since the infer job's tick 0):

  * the per-node price heatmap (price.csv, forward-filled onto a 1 s grid),
  * who held each node (LLM infer, batch, train) and reconfiguration overhead,
  * the LLM's decisions on a top row: a segment from when it read the window to
    when its plan landed, and a marker for what it did (bid or hold),
  * labeled points (A, B, C, ...) whose reasoning excerpts the paper quotes.

Writes, into --out:
  mb_eq11_1_llmAutoscaler.dat      gnuplot data (record type in column 1)
  mb_eq11_1_labels.tex             \\mbElevenQuote<ID>, \\mbElevenRun<ID>, \\mbElevenTime<ID>, \\mbElevenAction<ID>

mb_eq11_1_llmAutoscaler.gnuplot draws the figure (see plot.sh).

  python3 genPlot_mb_eq11_1_llmAutoscaler.py \\
      --run none=<campaigns>/thinking-none-01/llm \\
      --run low=<campaigns>/thinking-low-02/llm \\
      --run high=<campaigns>/thinking-high-01/llm \\
      --window 35:95 --out <dir>
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import re
from datetime import datetime, timezone
from pathlib import Path
import sys

if sys.version_info < (3, 11):  # datetime.fromisoformat() reads the logs' nanosecond timestamps from 3.11 on
    sys.exit(f"genPlot_mb_eq11_1_llmAutoscaler.py needs Python >= 3.11, this is {sys.version.split()[0]}")

PLOT = "mb_eq11_1_llmAutoscaler"
PANELS = {"none": (1, "No thinking"), "low": (2, "Low thinking"), "high": (3, "High thinking")}
NODES = ["A100_0001", "A100_0002", "H100_0001", "H100_0002"]  # y = 1..4
DECISION_ROW = 5
APP_CODE = {"llm-infer-app": 1, "batch-app": 2, "train-app": 3}
ACTION_CODE = {"bid": 1, "hold": 2, "rejected": 3}

# Default labels: (A) high thinking holds while batch-app is about to free an
# H100, (B) high thinking finally raises its bid and gets it, (C) the low
# thinking run's standing H100 bid, placed at 17 s, fills the moment batch-app
# releases the node. Quotes must be verbatim substrings of the logged reasoning.
DEFAULT_LABELS = [
    {"id": "A", "run": "high", "window": 82,
     "quote": "the user's best option is to hold the current state, as the bids are not getting filled"},
    {"id": "B", "run": "high", "window": 148,
     "quote": "The user can't bid below the market price, so this is the only way to get the H100s."},
    {"id": "C", "run": "low", "window": 20, "at": "acquire:H100",
     "quote": "Since the H100 is more efficient (150 per tick vs 100 for A100), maybe we should prioritize H100."},
]

LINE_TS = re.compile(r"^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) In state \d+ with tick at (\d+) ")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run", action="append", required=True, metavar="LEVEL=DIR",
                   help="thinking level (none, low, high) and its run_mixed.py variant directory (<campaign>/llm)")
    p.add_argument("--window", default="35:95", help="START:END in seconds since the infer job's tick 0")
    p.add_argument("--labels", type=Path, help="JSON list of labels (default: the built-in A/B/C)")
    p.add_argument("--out", type=Path, required=True, help="figures/eqs/mb/eq11/data in the paper repo")
    return p.parse_args()


def tick0(run_dir: Path) -> float:
    """Wall-clock time of the infer app's tick 0, from its container log."""
    log = next(run_dir.glob("logs/mixed_*.log"))
    on = False
    for line in log.read_text(errors="ignore").splitlines():
        if line.startswith("===== docker logs"):
            on = line.rstrip(" =").endswith("_llm-infer-app_1")
            continue
        if on and (m := LINE_TS.match(line)) and m.group(2) == "0":
            return datetime.strptime(m.group(1), "%Y/%m/%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
    raise SystemExit(f"{log}: no tick 0 line for the infer app")


def app_of(csv_path: str) -> str:
    return re.sub(r"^[0-9a-f]+_", "", Path(csv_path).stem).rsplit("_", 1)[0]


def load_run(run_dir: Path, lo: float, hi: float) -> dict:
    t0 = tick0(run_dir)
    exp = next(p for p in run_dir.glob("mixed_*") if p.is_dir())
    # price heatmap: event snapshots, forward-filled per node onto a 1 s grid
    snaps: dict[str, list[tuple[float, float]]] = {n: [] for n in NODES}
    with (exp / "price.csv").open() as f:
        for row in csv.DictReader(f):
            if row["node"] in snaps:
                snaps[row["node"]].append((float(row["ts"]) - t0, float(row["best_bid"])))
    grid = []
    for sec in range(int(lo), int(hi) + 1):
        for y, node in enumerate(NODES, start=1):
            prior = [p for t, p in sorted(snaps[node]) if t <= sec]
            price = prior[-1] if prior else (sorted(snaps[node])[0][1] if snaps[node] else 0.0)
            grid.append((sec, y, price))

    def spans(folder: str) -> list[tuple[str, str, float, float]]:
        out = []
        for path in sorted(glob.glob(str(exp / folder / "*.csv"))):
            with open(path) as f:
                for row in csv.DictReader(f):
                    a, b = int(row["xlow"]) / 1000 - t0, int(row["xhigh"]) / 1000 - t0
                    if b >= lo and a <= hi and row["label"] in NODES:
                        out.append((app_of(path), row["label"], max(a, lo), min(b, hi)))
        return out

    decisions = []
    log = next(run_dir.glob("decisions/*/*.jsonl"))
    for line in log.read_text().splitlines():
        r = json.loads(line)
        start = datetime.fromisoformat(r["ts"].replace("Z", "+00:00")).timestamp() - t0
        decisions.append({**r, "start": start, "land": start + r["latency_ms"] / 1000})
    return {"t0": t0, "grid": grid, "holds": spans("per_app"), "reconfig": spans("per_app_reconfig"),
            "decisions": decisions}


def action(d: dict) -> str:
    if d["outcome"] not in ("applied", "held"):
        return "rejected"
    return "hold" if d.get("tool") == "hold" else "bid"


def describe(d: dict) -> str:
    if action(d) == "hold":
        return "hold"
    buys = (d.get("arguments") or {}).get("buy", [])
    if not buys:
        return "empty plan"
    kinds = sorted({(b["type"], b["unit_price"]) for b in buys})
    return ", ".join(f"bid for {sum(1 for b in buys if (b['type'], b['unit_price']) == k)}x {k[0]} at {k[1]}" for k in kinds)


def for_paper(quote: str) -> str:
    """Qwen calls the tenant "the user"; the paper quotes it as [the tenant]."""
    return re.sub(r"\b([Tt])he user\b", lambda m: f"[{m.group(1)}he tenant]", quote)


def tex_escape(s: str) -> str:
    return re.sub(r"([_%&#$])", r"\\\1", s)


def main() -> None:
    args = parse_args()
    lo, hi = (float(x) for x in args.window.split(":"))
    runs = {}
    for spec in args.run:
        level, _, path = spec.partition("=")
        if level not in PANELS:
            raise SystemExit(f"unknown thinking level {level!r}; use {', '.join(PANELS)}")
        runs[level] = load_run(Path(path), lo, hi)
    labels = json.loads(args.labels.read_text()) if args.labels else DEFAULT_LABELS

    rows = [f"# {PLOT}: stacked price-heatmap traces by thinking level",
            f"# window {lo:g}..{hi:g} s since the infer job's tick 0; y 1..4 = {' '.join(NODES)}, y {DECISION_ROW} = LLM decisions",
            "# 9 0 xmin xmax cbmin cbmax                        window and color range",
            "# 0 panel t y price                                heatmap cell (1 s grid)",
            "# 1 panel y t_start t_end app(1 LLM,2 batch,3 train) node held",
            "# 2 panel y t_start t_end                          reconfiguration overhead",
            "# 3 panel t_read t_land action(1 bid,2 hold,3 rejected) thinking",
            "# 4 panel t y id                                   labeled point"]
    prices = [c[2] for r in runs.values() for c in r["grid"]]
    rows.append(f"9 0 {lo:g} {hi:g} {min(prices):.3f} {max(prices):.3f}")
    for level, r in runs.items():
        panel = PANELS[level][0]
        rows.append(f"\n# panel {panel}: {PANELS[level][1]}")
        rows += [f"0 {panel} {t} {y} {p:.3f}" for t, y, p in r["grid"]]
        rows += [f"1 {panel} {NODES.index(n) + 1} {a:.2f} {b:.2f} {APP_CODE[app]}" for app, n, a, b in r["holds"]]
        rows += [f"2 {panel} {NODES.index(n) + 1} {a:.2f} {b:.2f}" for _, n, a, b in r["reconfig"]]
        for d in r["decisions"]:
            if d["land"] >= lo and d["start"] <= hi:
                rows.append(f"3 {panel} {max(d['start'], lo):.2f} {min(d['land'], hi):.2f} {ACTION_CODE[action(d)]} {int(d['thinking'])}")

    macros = ["% Generated by genPlot_mb_eq11_1_llmAutoscaler.py; do not edit.",
              f"% Window {lo:g}--{hi:g} s since the inference job started."]
    for lab in labels:
        r = runs[lab["run"]]
        d = next(x for x in r["decisions"] if x["window"] == lab["window"])
        if lab["quote"] not in (d.get("reasoning") or ""):
            raise SystemExit(f"label {lab['id']}: quote is not in the reasoning of {lab['run']} window {lab['window']}")
        t, y = d["land"], DECISION_ROW
        if lab.get("at", "").startswith("acquire:"):
            kind = lab["at"].split(":", 1)[1]
            got = sorted((a, NODES.index(n) + 1) for app, n, a, b in r["holds"] if app == "llm-infer-app" and n.startswith(kind) and a > lo)
            if not got:
                raise SystemExit(f"label {lab['id']}: the {lab['run']} run acquires no {kind} inside the window")
            t, y = got[0]
        if not lo <= t <= hi:
            raise SystemExit(f"label {lab['id']} at {t:.1f} s is outside the window {lo:g}:{hi:g}")
        rows.append(f"4 {PANELS[lab['run']][0]} {t:.2f} {y} {lab['id']}")
        i = lab["id"]
        macros += [
            f"\\newcommand{{\\mbElevenQuote{i}}}{{{tex_escape(for_paper(lab['quote']))}}}",
            f"\\newcommand{{\\mbElevenRun{i}}}{{{PANELS[lab['run']][1].lower()}}}",
            f"\\newcommand{{\\mbElevenTime{i}}}{{{t:.0f}}}",
            f"\\newcommand{{\\mbElevenAction{i}}}{{{tex_escape(describe(d))}}}",
            f"\\newcommand{{\\mbElevenDecided{i}}}{{{d['start']:.0f}}}",
        ]

    # Per-level numbers the prose quotes, so the text follows the data.
    releases = []
    for level, r in runs.items():
        name = level.capitalize()
        lat = sorted(d["latency_ms"] / 1000 for d in r["decisions"])
        mid = len(lat) // 2
        median = lat[mid] if len(lat) % 2 else (lat[mid - 1] + lat[mid]) / 2
        gpu = sorted(a for app, n, a, b in r["holds"] if app == "llm-infer-app" and n.startswith("H100") and a > lo)
        releases += [b for app, n, a, b in r["holds"] if app == "batch-app" and n.startswith("H100") and b < hi]
        macros += [
            f"\\newcommand{{\\mbElevenDecisions{name}}}{{{len(lat)}}}",
            f"\\newcommand{{\\mbElevenLatency{name}}}{{{median:.1f}}}",
            f"\\newcommand{{\\mbElevenGpuAt{name}}}{{{gpu[0]:.0f}}}" if gpu else f"% no H100 acquired by the {level} run in the window",
        ]
    if releases:
        macros.append(f"\\newcommand{{\\mbElevenReleaseAt}}{{{min(releases):.0f}}}")

    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / f"{PLOT}.dat").write_text("\n".join(rows) + "\n")
    (args.out / "mb_eq11_1_labels.tex").write_text("\n".join(macros) + "\n")
    print(f"wrote {args.out / (PLOT + '.dat')} and mb_eq11_1_labels.tex ({len(labels)} labels, window {lo:g}:{hi:g} s)")


if __name__ == "__main__":
    main()

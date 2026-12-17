#!/usr/bin/env python3
"""Count the lines of EconAdapter / InfraMap code in evaluation/ (paper table tab:loc_econadapter).

Method (fixed before counting; see README.md):
  * A counted unit is one Go function, from its `func` line to its closing brace.
  * NCLOC = lines of that span that are neither blank nor comment-only
    (`//` lines and lines inside /* */ blocks). The signature and the closing
    brace count.
  * NCLOC-nolog additionally drops logging statements (statements that start with
    log.Print*/fmt.Print*), including their continuation lines.
  * "Price" = the function the tenant registers as its bid calculator (Price in
    cmd/<app>/main.go, plus the function it only delegates to). For the power
    InfraMap it is Price in apps/cloud-madcim/main.go.
  * "Profile" = the profiled-marginal-utility functions of the adapter the app
    uses (Profiled_marginal_* in its autoscaler package). For the power InfraMap
    it is the telemetry read Get_watts.
  * Helpers that Price calls (valuation, budgets, checkpoints) are not counted in
    these two columns; they are listed separately under "valuation helpers" for
    the tenants used in the evaluation, because there the pricing logic lives in them.

Usage: python3 econadapter_loc/count_loc.py [--root evaluation] [--json]
Only the Python standard library is used.
"""
import argparse
import json
import re
import sys
from pathlib import Path

EA = "apps/client-econagent"
FSM = f"{EA}/autoscaling-fwks/fsms"
# (row, paper row it corresponds to or None, column, file, function name)
SPEC = [
    ("Dynamo LLM inference (cmd/dynamo-app)", "Dynamo LLM inference", "price", f"{EA}/cmd/dynamo-app/main.go", "Price"),
    ("Dynamo LLM inference (cmd/dynamo-app)", "Dynamo LLM inference", "profile", f"{EA}/autoscaling-fwks/dynamo-configurator/dynamo-configurator.go", "Profiled_marginal_util_ttft"),
    ("Sailor ML training (cmd/sailor-app)", "Sailor ML training", "price", f"{EA}/cmd/sailor-app/main.go", "Price"),
    ("Sailor ML training (cmd/sailor-app)", "Sailor ML training", "profile", f"{EA}/autoscaling-fwks/sailor-planner/sailor_planner.go", "Profiled_marginal_util_tput"),
    ("Power InfraMap (cloud-madcim)", "InfraMaps: Power Traces", "price", "apps/cloud-madcim/main.go", "Price"),
    ("Power InfraMap (cloud-madcim)", "InfraMaps: Power Traces", "profile", "apps/cloud-madcim/telemetry-fwks/fsms/telemetry_fsm.go", "Get_watts"),
    # tenants that run in the evaluation
    ("batch tenant (cmd/batch-app, evaluated)", "Parabricks Batch Genomics", "price", f"{EA}/cmd/batch-app/main.go", "Price"),
    ("batch tenant (cmd/batch-app, evaluated)", "Parabricks Batch Genomics", "profile", f"{FSM}/batchslo_fsm.go", "Profiled_marginal_util_tput"),
    ("batch tenant (cmd/batch-app, evaluated)", "Parabricks Batch Genomics", "profile", f"{FSM}/batchslo_fsm.go", "Profiled_marginal_util_availability"),
    ("batch tenant (cmd/batch-app, evaluated)", "Parabricks Batch Genomics", "profile", f"{FSM}/batchslo_fsm.go", "Profiled_marginal_utility"),
    ("batch tenant (cmd/batch-app, evaluated)", None, "valuation helpers", f"{FSM}/batchslo_fsm.go", "Value_per_work"),
    ("batch tenant (cmd/batch-app, evaluated)", None, "valuation helpers", f"{FSM}/batchslo_fsm.go", "Useful_rate"),
    ("inference tenant (cmd/infer-app, evaluated)", None, "price", f"{EA}/cmd/infer-app/main.go", "Price"),
    ("inference tenant (cmd/infer-app, evaluated)", None, "profile", f"{FSM}/llminfer_fsm.go", "Profiled_marginal_util_tput"),
    ("inference tenant (cmd/infer-app, evaluated)", None, "profile", f"{FSM}/llminfer_fsm.go", "Profiled_marginal_util_availability"),
    ("inference tenant (cmd/infer-app, evaluated)", None, "valuation helpers", f"{FSM}/llminfer_fsm.go", "Value_per_work"),
    ("inference tenant (cmd/infer-app, evaluated)", None, "valuation helpers", f"{FSM}/llminfer_fsm.go", "Useful_rate"),
    ("training tenant (cmd/train-app, evaluated)", None, "price", f"{EA}/cmd/train-app/main.go", "Price"),
    ("training tenant (cmd/train-app, evaluated)", None, "price", f"{FSM}/fttrain_fsm.go", "CalcNodePrice"),
    ("training tenant (cmd/train-app, evaluated)", None, "profile", f"{FSM}/fttrain_fsm.go", "Profiled_marginal_util_tput"),
    ("training tenant (cmd/train-app, evaluated)", None, "profile", f"{FSM}/fttrain_fsm.go", "Profiled_marginal_util_availability"),
    ("training tenant (cmd/train-app, evaluated)", None, "profile", f"{FSM}/fttrain_fsm.go", "Profiled_marginal_gap_reduction"),
    ("training tenant (cmd/train-app, evaluated)", None, "valuation helpers", f"{FSM}/fttrain_fsm.go", "Value_per_work"),
    ("training tenant (cmd/train-app, evaluated)", None, "valuation helpers", f"{FSM}/fttrain_fsm.go", "Useful_rate"),
]
# numbers printed in the paper (Table 2), for the side-by-side table
PAPER = {"Dynamo LLM inference": (17, 55), "Sailor ML training": (23, 34),
         "Parabricks Batch Genomics": (12, 17), "InfraMaps: Power Traces": (8, 5)}

LOG_START = re.compile(r"^\s*(log\.(Print|Fatal|Panic)\w*|fmt\.Print\w*)\(")


def strip_code(line: str, in_block: bool) -> tuple[str, bool]:
    """Return the line without comments and string/rune contents, and the block-comment state."""
    out, i, n = [], 0, len(line)
    while i < n:
        if in_block:
            j = line.find("*/", i)
            if j < 0:
                return "".join(out), True
            i, in_block = j + 2, False
            continue
        c = line[i]
        if line.startswith("//", i):
            break
        if line.startswith("/*", i):
            in_block, i = True, i + 2
            continue
        if c in "\"'`":
            j = i + 1
            while j < n and line[j] != c:
                j += 2 if (line[j] == "\\" and c != "`") else 1
            out.append(c + c)
            i = j + 1
            continue
        out.append(c)
        i += 1
    return "".join(out), in_block


def find_func(lines: list[str], name: str) -> tuple[int, int]:
    pat = re.compile(r"^func\s+(\([^)]*\)\s*)?" + re.escape(name) + r"\s*\(")
    starts = [i for i, l in enumerate(lines) if pat.match(l)]
    if len(starts) != 1:
        raise SystemExit(f"function {name}: found {len(starts)} definitions")
    depth, seen, in_block = 0, False, False
    for j in range(starts[0], len(lines)):
        code, in_block = strip_code(lines[j], in_block)
        depth += code.count("{") - code.count("}")
        seen = seen or "{" in code
        if seen and depth == 0:
            return starts[0], j
    raise SystemExit(f"function {name}: no closing brace")


def count(lines: list[str], a: int, b: int) -> tuple[int, int]:
    ncloc = nolog = 0
    in_block, in_log, paren = False, False, 0
    for raw in lines[a:b + 1]:
        code, in_block = strip_code(raw, in_block)
        if not code.strip():
            continue
        ncloc += 1
        if not in_log and LOG_START.match(code):
            in_log, paren = True, 0
        if in_log:
            paren += code.count("(") - code.count(")")
            if paren <= 0:
                in_log = False
            continue
        nolog += 1
    return ncloc, nolog


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--root", default=str(Path(__file__).resolve().parent.parent / "evaluation"))
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    root = Path(a.root)
    rows, per_func = {}, []
    for row, paper_row, col, rel, fn in SPEC:
        lines = (root / rel).read_text().splitlines()
        s, e = find_func(lines, fn)
        nc, nl = count(lines, s, e)
        per_func.append({"row": row, "column": col, "file": rel, "function": fn,
                         "lines": f"{s + 1}-{e + 1}", "ncloc": nc, "ncloc_nolog": nl})
        r = rows.setdefault(row, {"paper_row": paper_row, "price": [0, 0], "profile": [0, 0],
                                  "valuation helpers": [0, 0]})
        r[col][0] += nc
        r[col][1] += nl
    if a.json:
        print(json.dumps({"functions": per_func, "rows": rows}, indent=2))
        return 0
    print("Per function (NCLOC / NCLOC without logging statements):")
    for f in per_func:
        print(f"  {f['ncloc']:4d} {f['ncloc_nolog']:4d}  {f['column']:<17} {f['file']}:{f['lines']} {f['function']}")
    print()
    hdr = f"{'row':<44} {'price':>9} {'profile':>9} {'helpers':>9}   paper price/profile"
    print(hdr)
    print("-" * len(hdr))
    for row, r in rows.items():
        p = PAPER.get(r["paper_row"] or "")
        fmt = lambda v: f"{v[0]}/{v[1]}" if v[0] else "-"
        paper = f"{p[0]}/{p[1]}  ({r['paper_row']})" if p else "(not in the paper table)"
        print(f"{row:<44} {fmt(r['price']):>9} {fmt(r['profile']):>9} {fmt(r['valuation helpers']):>9}   {paper}")
    print("\nprice/profile/helpers cells: NCLOC/NCLOC-without-logging.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

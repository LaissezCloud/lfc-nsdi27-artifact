#!/usr/bin/env bash
# Usage: plot.sh [--allow-partial] RUN_DIR [OUT_DIR]
#   RUN_DIR  a result dir written by run.py (out/<stamp>/, or updated/array; updated means updated/array)
# Writes scalability.{dat,txt,ops,pdf} into OUT_DIR (default: next to this script).
# Missing operations always give an empty panel; --allow-partial (from ./lc plot) is accepted.
set -euo pipefail
[ "${1:-}" = --allow-partial ] && shift
D="${1:?usage: plot.sh RUN_DIR [OUT_DIR]}"
D="$(cd "$D" && pwd)"
[ -f "$D/points.jsonl" ] || [ ! -d "$D/array" ] || D="$D/array"
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${2:-$HERE}"
mkdir -p "$OUT"; OUT="$(cd "$OUT" && pwd)"
cd "$OUT"
python3 "$HERE/summarize.py" "$D"
gnuplot -e "DATA='scalability.dat'; OUT='scalability.pdf'; PRESENT='$(cat scalability.ops)'" "$HERE/scalability.gnuplot"
echo "wrote $OUT/scalability.pdf"

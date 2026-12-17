#!/usr/bin/env bash
# Usage: plot_parallel.sh RUN_DIR...
#   RUN_DIR  result dirs written by run.py run, with or without --trees or --no-array
#            (out/<stamp>/, or directories in updated/)
# Draws the throughput of all of them into one figure: scalability_parallel.{dat,txt,runs,pdf}
# in $OUT (default: next to this script).
set -euo pipefail
[ $# -ge 1 ] || { echo "usage: plot_parallel.sh RUN_DIR..." >&2; exit 2; }
HERE="$(cd "$(dirname "$0")" && pwd)"
RUNS=(); for d in "$@"; do RUNS+=("$(cd "$d" && pwd)"); done
OUT="${OUT:-$HERE}"; mkdir -p "$OUT"; cd "$OUT"
python3 "$HERE/summarize.py" --compare "${RUNS[@]}"
gnuplot "$HERE/scalability_parallel.gnuplot"
echo "wrote $PWD/scalability_parallel.pdf"

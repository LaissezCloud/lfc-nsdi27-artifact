#!/usr/bin/env bash
# usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR]
# Summarises DATA_DIR (updated/ or an `lc run` out/ dir) into cost_efficiency.dat
# and draws cost_efficiency.pdf. Output goes to OUT_DIR; default: DATA_DIR itself.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# --allow-partial: plot an incomplete result (see summarise.py)
flags=(); args=()
for x in "$@"; do case $x in --allow-partial) flags+=(--allow-partial);; *) args+=("$x");; esac; done
set -- "${args[@]}"
data=$(cd "$1" && pwd)
if [ $# -ge 2 ]; then out=$(mkdir -p "$2" && cd "$2" && pwd)
else out=$data; fi
python3 -I "$here/summarise.py" "$data" -o "$out/cost_efficiency.dat" ${flags[@]+"${flags[@]}"}
gnuplot -e "DATA='$out/cost_efficiency.dat'; OUT='$out/cost_efficiency.pdf'" "$here/cost_efficiency.gnuplot" \
  || { rm -f "$out/cost_efficiency.pdf"; exit 1; }
echo "wrote $out/cost_efficiency.dat and $out/cost_efficiency.pdf"

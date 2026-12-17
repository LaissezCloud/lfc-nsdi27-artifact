#!/usr/bin/env bash
# usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR]
# Summarises DATA_DIR (updated/ or an `lc run` out/ dir) into subscription_ratio.dat
# and draws subscription_ratio.pdf. Output goes to OUT_DIR; default: DATA_DIR itself.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# --allow-partial: plot an incomplete result (see summarise.py)
flags=(); args=()
for x in "$@"; do case $x in --allow-partial) flags+=(--allow-partial);; *) args+=("$x");; esac; done
set -- "${args[@]}"
data=$(cd "$1" && pwd)
if [ $# -ge 2 ]; then out=$(mkdir -p "$2" && cd "$2" && pwd)
else out=$data; fi
python3 -I "$here/summarise.py" "$data" -o "$out/subscription_ratio.dat" ${flags[@]+"${flags[@]}"}
cells=$(awk '$1==1 {printf "%s%s%s", sep, $2, $3; sep=" "}' "$out/subscription_ratio.dat")
# x tick labels: each group's demand/supply ratio, from block 1 of the .dat
tg=$(awk '$1==1 && !seen[$2]++ {printf "%s%s", sep, $2; sep=" "}' "$out/subscription_ratio.dat")
tr=$(awk '$1==1 && !seen[$2]++ {printf "%s%.2f", sep, $4; sep=" "}' "$out/subscription_ratio.dat")
gnuplot -e "DATA='$out/subscription_ratio.dat'; CELLS='$cells'; TG='$tg'; TR='$tr'; OUT='$out/subscription_ratio.pdf'" "$here/subscription_ratio.gnuplot" \
  || { rm -f "$out/subscription_ratio.pdf"; exit 1; }
echo "wrote $out/subscription_ratio.dat and $out/subscription_ratio.pdf"

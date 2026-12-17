#!/usr/bin/env bash
# usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR]
# Summarises DATA_DIR (paper/, updated/ or an `lc run` out/ dir) into spot_price.dat
# and draws spot_price.pdf. Output goes to OUT_DIR; default: this directory for
# paper/, otherwise DATA_DIR itself.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# --allow-partial: plot an incomplete result (see summarise.py); paper/ always uses --fill-alone
flags=(); args=()
for x in "$@"; do case $x in --allow-partial) flags+=(--allow-partial);; *) args+=("$x");; esac; done
set -- "${args[@]}"
data=$(cd "$1" && pwd)
[ "$data" = "$here/paper" ] && flags=(--fill-alone)
if [ $# -ge 2 ]; then out=$(mkdir -p "$2" && cd "$2" && pwd)
elif [ "$data" = "$here/paper" ]; then out=$here
else out=$data; fi
python3 -I "$here/summarise.py" "$data" -o "$out/spot_price.dat" ${flags[@]+"${flags[@]}"}
gnuplot -e "DATA='$out/spot_price.dat'; OUT='$out/spot_price.pdf'" "$here/spot_price.gnuplot" \
  || { rm -f "$out/spot_price.pdf"; exit 1; }
echo "wrote $out/spot_price.dat and $out/spot_price.pdf"

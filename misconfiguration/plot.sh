#!/usr/bin/env bash
# usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR]
# Summarises DATA_DIR (updated/ or an `lc run` out/ dir) into misconfiguration.dat
# and draws misconfiguration.pdf. Output goes to OUT_DIR; default: DATA_DIR itself.
set -euo pipefail
name=misconfiguration
here=$(cd "$(dirname "$0")" && pwd)
# --allow-partial: plot an incomplete result (see summarise.py)
flags=(); args=()
for x in "$@"; do case $x in --allow-partial) flags+=(--allow-partial);; *) args+=("$x");; esac; done
set -- "${args[@]}"
data=$(cd "$1" && pwd)
if [ $# -ge 2 ]; then out=$(mkdir -p "$2" && cd "$2" && pwd)
else out=$data; fi
python3 -I "$here/summarise.py" $name "$data" -o "$out/$name.dat" --vars "$out/$name.vars" ${flags[@]+"${flags[@]}"}
. "$out/$name.vars"
rm -f "$out/$name.vars"
cd "$here" && gnuplot -e "DATA='$out/$name.dat'; OUT='$out/$name.pdf'${REF2:+; REF2=$REF2}${REF3:+; REF3=$REF3}${REF4:+; REF4=$REF4}" "$here/$name.gnuplot" \
  || { rm -f "$out/$name.pdf"; exit 1; }
echo "wrote $out/$name.dat and $out/$name.pdf"

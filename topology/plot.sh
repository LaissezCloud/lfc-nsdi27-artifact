#!/usr/bin/env bash
# usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR] [TRACE_REP]
# Summarises DATA_DIR (an `lc run topology` out/ dir) and draws topology.pdf: the placement over time
# in one run per arm (Figure 9; default the median seed by aware/blind throughput ratio).
# topology.dat holds its data, topology.summary.txt lists all runs. OUT_DIR defaults to DATA_DIR.
# A missing unit stops the script with status 1; --allow-partial plots the seeds that exist.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
flags=(); args=()
for x in "$@"; do case $x in --allow-partial) flags+=(--allow-partial);; *) args+=("$x");; esac; done
set -- "${args[@]}"
data=$(cd "${1:?usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR] [TRACE_REP]}" && pwd)
out=$(mkdir -p "${2:-$data}" && cd "${2:-$data}" && pwd)
cd "$here"
b=topology
t="$out/.$b"   # summarise.py writes $t.dat (all seeds) and ${t}_trace.dat (one run per arm)
python3 -I "$here/summarise.py" "$data" --pair nordma -o "$t" --trace-rep "${3:-median}" \
  --vars "$t.vars" ${flags[@]+"${flags[@]}"} | tee "$out/$b.summary.txt"
. "$t.vars"; rm -f "$t.vars" "$t.dat"
mv "${t}_trace.dat" "$out/$b.dat"
gnuplot -e "DATA='$out/$b.dat'; OUT='$out/$b.pdf'; YTICS_OFF='$YTICS_OFF'; YTICS_ON='$YTICS_ON'; NY_OFF=$NY_OFF; NY_ON=$NY_ON; MISS_OFF=$MISS_OFF; MISS_ON=$MISS_ON; XMAX=$XMAX; DOMS='$DOMS'; XLABEL='$XLABEL'" "$here/topology.gnuplot" \
  || { rm -f "$out/$b.pdf"; exit 1; }
echo "wrote $b.{dat,pdf,summary.txt} into $out"

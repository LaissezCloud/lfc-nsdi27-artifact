#!/usr/bin/env bash
# Usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR] [ARMS...]
#   DATA_DIR = an ./lc run --out dir; default arms: power nopower swapped fcfs; OUT_DIR defaults to DATA_DIR
# Summarises every repeat (<unit>, <unit>.r2, ...) into power_steering_<arm>_r<k>.{dat,txt,json},
# writes power_steering_repeats.txt (per repeat: share of node-ticks in the dearer row, spend and goal
# per tenant) and plots, per arm, the repeat with the median share as power_steering_<arm>.pdf.
# A missing arm stops the script with status 1 after the other arms are plotted; with
# --allow-partial it is only skipped (each arm is plotted on its own, nothing is normalised).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
partial=0; args=(); for x in "$@"; do if [ "$x" = --allow-partial ]; then partial=1; else args+=("$x"); fi; done; set -- "${args[@]}"
D="$(cd "${1:?usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR] [ARMS...]}" && pwd)"; shift
OUT="$D"; if [ $# -gt 0 ]; then OUT="$(mkdir -p "$1" && cd "$1" && pwd)"; shift; fi
ARMS=("$@"); [ ${#ARMS[@]} -gt 0 ] || ARMS=(power nopower swapped fcfs)
U=exp_eq3_1_run_001_batch-app_2__train-app_1
SETS=(); missing=()
for arm in "${ARMS[@]}"; do
  JS=()
  for dir in "$D/$arm/$U" "$D/$arm/$U".r*; do
    [ -f "$dir/stats.csv" ] || continue
    k=1; case "$dir" in *.r[0-9]*) k="${dir##*.r}";; esac
    python3 "$HERE/summarize.py" "$dir" "$OUT/power_steering_${arm}_r$k" > /dev/null
    JS+=("power_steering_${arm}_r$k.json")   # relative to OUT: power_steering_repeats.txt names no host path
  done
  [ ${#JS[@]} -gt 0 ] || { echo "skip $arm: no results"; missing+=("$arm/$U"); continue; }
  SETS+=("$arm=$(IFS=,; echo "${JS[*]}")")
done
[ ${#SETS[@]} -gt 0 ] || { echo "plot.sh: no results under $D" >&2; exit 1; }
(cd "$OUT" && python3 "$HERE/repeats.py" "${SETS[@]}") | tee "$OUT/power_steering_repeats.txt" | grep -v '^plot '
grep '^plot ' "$OUT/power_steering_repeats.txt" | while read -r _ arm js; do
  base="$OUT/${js%.json}"
  gnuplot -e "DATA='$base.dat'; OUT='$OUT/power_steering_$arm.pdf'; COMMON='$HERE/../harness/plots/common.gnuplot'" "$HERE/timeline.gnuplot" \
    || { rm -f "$OUT/power_steering_$arm.pdf"; exit 1; }
done
echo "wrote power_steering_<arm>.pdf, power_steering_<arm>_r<k>.{dat,txt,json} and power_steering_repeats.txt into $OUT"
if [ ${#missing[@]} -gt 0 ] && [ $partial = 0 ]; then
  echo "plot.sh: missing unit(s): ${missing[*]}. Run them, or pass --allow-partial" >&2; exit 1
fi

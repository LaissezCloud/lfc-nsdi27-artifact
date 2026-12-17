#!/usr/bin/env bash
# Usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR]
#   DATA_DIR = an ./lc run --out dir, holding lfc/<unit>/ and lfc-arrival/arrival/
# Writes price_response_<unit>.{dat,txt,pdf} into OUT_DIR (default: DATA_DIR itself).
# A missing unit stops the script with status 1 after the other unit is plotted; with
# --allow-partial it is only skipped (each unit is plotted on its own, nothing is normalised).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
partial=0; args=(); for x in "$@"; do if [ "$x" = --allow-partial ]; then partial=1; else args+=("$x"); fi; done; set -- "${args[@]}"
D=$(cd "${1:?usage: plot.sh [--allow-partial] DATA_DIR [OUT_DIR]}" && pwd)
out=$(mkdir -p "${2:-$D}" && cd "${2:-$D}" && pwd)
cd "$here"
missing=()
for au in lfc/single lfc/batch4 lfc-arrival/arrival; do
  u=${au#*/}
  [ -f "$D/$au/stats.csv" ] || { echo "skip $u: no $D/$au/stats.csv"; missing+=("$au"); continue; }
  python3 summarize.py "$D/$au" "$out/price_response_$u"
  gnuplot -e "DATA='$out/price_response_$u.dat'; OUT='$out/price_response_$u.pdf'; COMMON='../harness/plots/common.gnuplot'" timeline.gnuplot \
    || { rm -f "$out/price_response_$u.pdf"; exit 1; }
  cat "$out/price_response_$u.txt"
done
echo "wrote price_response_<unit>.{dat,txt,pdf} into $out"
if [ ${#missing[@]} -gt 0 ] && [ $partial = 0 ]; then
  echo "plot.sh: missing unit(s): ${missing[*]}. Run them, or pass --allow-partial" >&2; exit 1
fi

#!/usr/bin/env bash
# Usage: plot.sh [DATA_DIR]   (default: paper)
# DATA_DIR holds thinking-none-01/, thinking-low-02/, thinking-high-01/ (each with llm/).
# Writes mb_eq11_1_llmAutoscaler.dat, mb_eq11_1_labels.tex and mb_eq11_1_llmAutoscaler.pdf here.
set -euo pipefail
cd "$(dirname "$0")"
args=(); for x in "$@"; do [ "$x" = --allow-partial ] || args+=("$x"); done; set -- ${args[@]+"${args[@]}"}
D="${1:-paper}"
python3 genPlot_mb_eq11_1_llmAutoscaler.py \
  --run none="$D/thinking-none-01/llm" --run low="$D/thinking-low-02/llm" --run high="$D/thinking-high-01/llm" \
  --window 35:95 --out .
gnuplot -e "DATA='mb_eq11_1_llmAutoscaler.dat'; OUT='mb_eq11_1_llmAutoscaler.pdf'" mb_eq11_1_llmAutoscaler.gnuplot \
  || { rm -f "mb_eq11_1_llmAutoscaler.pdf"; exit 1; }
echo "wrote $(pwd)/mb_eq11_1_llmAutoscaler.pdf"

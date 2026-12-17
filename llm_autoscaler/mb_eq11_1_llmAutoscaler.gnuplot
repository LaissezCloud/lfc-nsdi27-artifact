# mb_eq11_1: LLM autoscaler traces by thinking level (gnuplot 5.4+).
# Adapted from the paper's figures/eqs/mb/eq11/mb_eq11_1_llmAutoscaler.gp: colours
# inlined, data and output paths given as variables.
#   gnuplot -e "DATA='mb_eq11_1_llmAutoscaler.dat'; OUT='mb_eq11_1_llmAutoscaler.pdf'" mb_eq11_1_llmAutoscaler.gnuplot
# Rows 1-4 are the cluster's nodes (price heatmap underneath, holders on top); row 5 is
# the LLM's decisions: a segment from when it read telemetry to when its plan landed,
# ending in a triangle (bid) or square (hold). Circled letters are the quoted points.
reset
purp_cb = "#33159e"; blue_cb = "#6d8ef7"; gree_cb = "#61d19b"; oran_cb = "#f0c46b"
set term pdfcairo font "Times,18" size 5in,5.2in
set output OUT

stats DATA using ($1==9 ? $3 : 1/0) name "XMIN" nooutput
stats DATA using ($1==9 ? $4 : 1/0) name "XMAX" nooutput
stats DATA using ($1==9 ? $5 : 1/0) name "CBLO" nooutput
stats DATA using ($1==9 ? $6 : 1/0) name "CBHI" nooutput

llm_c = purp_cb
batch_c = gree_cb
train_c = blue_cb
reconfig_c = oran_cb
hold_c = "#808080"

LMARGIN = 0.22
RMARGIN = 0.97
TMARGIN = 0.93
BMARGIN = 0.21
set multiplot layout 3,1 margins LMARGIN,RMARGIN,BMARGIN,TMARGIN spacing 0.0,0.035

set border 1 lw 2
set tics out
set grid xtics lw 1
set style fill solid 1.0 noborder
set style textbox opaque noborder margins 0.5,0.5
set xrange [XMIN_mean:XMAX_mean]
set yrange [0.5:5.6]
set ytics ("A100.1" 1, "A100.2" 2, "H100.1" 3, "H100.2" 4, "Qwen3-4B" 5) scale 0 nomirror
set xtics autofreq nomirror scale 0
set format x ""
unset xlabel

set palette gray
set palette negative
set cbrange [CBLO_mean-0.25:CBHI_mean+0.25]
set colorbox horizontal user origin screen LMARGIN,0.075 size screen (RMARGIN-LMARGIN),0.022
unset cblabel
set label 302 "Price ($)" at screen LMARGIN-0.02, screen 0.086 right front
set cbtics 0.25
set format cb "%.2f"

set key at screen 0.5, screen 0.995 center top horizontal samplen 1.2 spacing 0.9 width -0.5 maxcols 5

HEAT(p) = sprintf("< awk '($1 == 0 && $2 == %d) {print $3, $4, $5}' \"%s\"", p, DATA)
PANEL_NAMES = "\"No thinking\" \"Low thinking\" \"High thinking\""

do for [p=1:3] {
  if (p == 3) {
    set format x "%g"
    set xlabel "Time since inference job start (s)" offset 0,0.6
  }
  if (p > 1) {
    unset colorbox
    unset key
  }
  set ylabel word(PANEL_NAMES, p) offset -0.4,0
  plot \
    HEAT(p) using 1:2:3 with image pixels notitle, \
    DATA using (($1==1 && $2==p && $6==1) ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb llm_c title (p==1 ? "LLM infer" : ""), \
    DATA using (($1==1 && $2==p && $6==2) ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb batch_c title (p==1 ? "Batch" : ""), \
    DATA using (($1==1 && $2==p && $6==3) ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb train_c title (p==1 ? "Train" : ""), \
    DATA using (($1==2 && $2==p) ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb reconfig_c title (p==1 ? "Reconfig" : ""), \
    DATA using (($1==3 && $2==p) ? $3 : 1/0):(5):($4-$3):(0) with vectors nohead lw 2 lc rgb "#404040" notitle, \
    DATA using (($1==3 && $2==p && $5==1) ? $4 : 1/0):(5) with points pt 9 ps 1.1 lc rgb llm_c title (p==1 ? "Bid" : ""), \
    DATA using (($1==3 && $2==p && $5==2) ? $4 : 1/0):(5) with points pt 5 ps 0.9 lc rgb hold_c title (p==1 ? "Hold" : ""), \
    DATA using (($1==3 && $2==p && $5==3) ? $4 : 1/0):(5) with points pt 2 ps 1.1 lw 2 lc rgb "#c0392b" notitle, \
    DATA using (($1==4 && $2==p) ? $3 : 1/0):4 with points pt 6 ps 2.4 lw 2 lc rgb "#000000" notitle, \
    DATA using (($1==4 && $2==p) ? $3 : 1/0):($4+0.62):5 with labels boxed font ",14" tc rgb "#000000" notitle
}

unset multiplot
unset label 302
set output

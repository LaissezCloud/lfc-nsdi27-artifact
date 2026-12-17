# usage: gnuplot -e "DATA='topology.dat'; OUT='topology.pdf'; YTICS_OFF='...'; YTICS_ON='...'; NY_OFF=4; NY_ON=4; XMAX=40; XLABEL='Time (min)'" topology.gnuplot
# Figure 9 (paper: figures/eqs/eq1/eq1_4_topo_stack.gp) from one seed per arm: top = topology-oblivious
# bidding (dataset 0, "Anywhere"), bottom = topology-aware (dataset 1, "Scale Up"). Rows = the nodes of
# the cluster, the same in both panels; thin lines separate the scale-up domains. Blue = training job, green = other tenants ("Other Apps"), orange = reconfiguration, dashed = a
# tenant moving to another node, arrows = the training job's nodes synchronising
# (white-edged, as they cross its bars). Row labels: node (scale-up domain). Columns: summarise.py.
# The key sits above the panels, so it hides no bar; "Other Apps" is listed only if green bars exist.
load "../harness/plots/common.gnuplot"
set output OUT
if (!exists("MISS_OFF")) MISS_OFF = 0
if (!exists("MISS_ON")) MISS_ON = 0
if (!exists("XLABEL")) XLABEL = "Time (min)"
if (!exists("DOMS")) DOMS = ""

LMARGIN = 0.22
RMARGIN = 0.88
stats DATA using ($1==2 ? 1 : 0) nooutput
APP2 = (STATS_sum > 0) ? "Other Apps" : ""
# Each panel is as high as its number of rows, so rows have the same pitch in both panels; the page (5in wide)
# is 2.5in high or, with more rows, as high as a row pitch of 0.17in needs. Row labels are 90% of
# the row pitch (18pt at most). Margins in inches: 0.575 below, 0.5 or 0.3 above for the key, 0.12 between.
NROWS = (NY_OFF > 0 ? NY_OFF : 1) + (NY_ON > 0 ? NY_ON : 1)
PH = 0.575 + 0.5 + 0.12 + NROWS * 0.17
PH = (PH > 2.5) ? PH : 2.5
set term pdfcairo font "Times,18" size 5in, PH * 1in
BMARGIN = 0.575 / PH
TMARGIN = 1.0 - ((strlen(APP2) > 0) ? 0.5 : 0.3) / PH  # room for one or two key rows
VSPACING = 0.12 / PH
HROW = (TMARGIN - BMARGIN - VSPACING) / NROWS
YFONT = sprintf(",%d", (HROW * PH * 72 * 0.9 < 18) ? int(HROW * PH * 72 * 0.9) : 18)
TOP_B = TMARGIN - HROW * (NY_OFF > 0 ? NY_OFF : 1)
BOT_T = BMARGIN + HROW * (NY_ON > 0 ? NY_ON : 1)

set multiplot
do for [i=1:words(DOMS)] { set arrow 300+i from graph 0, first real(word(DOMS,i)) to graph 1, first real(word(DOMS,i)) nohead lw 1 lc rgb "#808080" front }
set lmargin at screen LMARGIN; set rmargin at screen RMARGIN
set tmargin at screen TMARGIN; set bmargin at screen TOP_B

set title ""
set border 1 lw 2 lc rgb "#808080"
set tics out textcolor rgb "#000000"
set grid xtics lw 1
set style fill solid 1.0 noborder
set xrange [0:XMAX]
set label 201 "Topology Domain" at screen 0.975, screen ((BMARGIN + TMARGIN) / 2.0) center rotate by 90 front

reconfig_c = oran_cb
trace_c = blue_cb
app_2_c = gree_cb

set xlabel ""
set format x ""
set xtics autofreq nomirror scale 0
unset ylabel  # the paper sets "resource"; its row labels push it off the page
set y2label "Anywhere" offset 1.0,0
unset y2tics
set key at screen ((LMARGIN + RMARGIN) / 2.0), screen 0.995 center top horizontal samplen 1.1 spacing 1.1 width -1 font ',15'

# I = dataset, Y = its ytics, N = its rows, M = 1 if that arm's run is missing, D = the training job's
# progress at its deadline (summarise.py, from stats.csv), above the panel's right end
PANEL = "set yrange [0.5:N+0.5]; if (strlen(Y) > 0) { eval 'set ytics ('.Y.') scale 0 nomirror font YFONT' } else { unset ytics }; " . \
        "if (M) { set label 202 'no run' at graph 0.5, graph 0.5 center } else { unset label 202 }; " . \
        "plot DATA index I using ($1==1 ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb trace_c title 'Training App', " . \
        "DATA index I using ($1==2 ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb app_2_c title APP2, " . \
        "DATA index I using ($1==3 ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb reconfig_c notitle, " . \
        "DATA index I using ($1==4 ? 0 : 1/0):(0):4:5:($3-0.3):($3+0.3) with boxxyerrorbars lc rgb reconfig_c notitle, " . \
        "DATA index I using ($1==5 ? $2 : 1/0):3 with lines lw 2 dt 2 lc rgb trace_c notitle, " . \
        "DATA index I using ($1==5 ? $2 : 1/0):3 with points pt 7 ps 0.6 lc rgb trace_c notitle, " . \
        "DATA index I using ($1==6 ? $2 : 1/0):3 with lines lw 2 dt 2 lc rgb app_2_c notitle, " . \
        "DATA index I using ($1==6 ? $2 : 1/0):3 with points pt 7 ps 0.6 lc rgb app_2_c notitle, " . \
        "DATA index I using ($1==7 ? $2 : 1/0):3:(0):($4-$3) with vectors heads nofilled front lw 5 dt solid lc rgb 'white' notitle, " . \
        "DATA index I using ($1==7 ? $2 : 1/0):3:(0):($4-$3) with vectors heads nofilled front lw 2 dt solid lc rgb trace_c title 'Synchronization'"

I = 0; Y = YTICS_OFF; N = NY_OFF; M = MISS_OFF
eval PANEL

unset key; unset label 201
set xlabel XLABEL
set format x "%g"
set xtics autofreq nomirror scale default
set y2label "Scale Up" offset 1.0,0
set tmargin at screen BOT_T; set bmargin at screen BMARGIN
I = 1; Y = YTICS_ON; N = NY_ON; M = MISS_ON
eval PANEL

unset multiplot
unset label 201
set output

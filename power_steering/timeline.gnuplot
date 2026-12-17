# One power_steering unit in the layout of the paper's figure (pwr_stack.gp): the operator's price
# per node as a grey heat map (darker = dearer) with the tenants' holdings on top (orange: restart,
# dashed: a tenant's move to another node), and the power utilisation of each row's PDU below.
# Data: summarize.py.
#   gnuplot -e "DATA='x.dat'; OUT='x.pdf'; COMMON='harness/plots/common.gnuplot'" timeline.gnuplot
load COMMON
set term pdfcairo font "Times,18" size 5in,2.5in noenhanced
set output OUT

# x: trace minutes (wall seconds since the first price snapshot x the replay rate / 60)
RATE = real(system(sprintf("awk '$2==\"trace_rate\"{print $3; exit}' %s", DATA)))
XS = RATE / 60.0
LABELS = system(sprintf("awk '$2==\"pdu_labels\"{print $3, $4; exit}' %s", DATA))
NLINK = int(system(sprintf("awk '/^# index 6/{f=1;next} f && NF==3 && $2 >= 0 {n++} END{print n+0}' %s", DATA)))
NHEAT = int(system(sprintf("awk '/^# index 5/{f=1;next} /^# index 6/{f=0} f && $1 != \"none\" && NF==5 {n++} END{print n+0}' %s", DATA)))
stats DATA index 0 using 1 name "T" nooutput
stats DATA index 0 using 2 name "UA" nooutput
stats DATA index 0 using 3 name "UB" nooutput
U_MIN = (UA_min < UB_min ? UA_min : UB_min)
U_MAX = (UA_max > UB_max ? UA_max : UB_max)
NT = int(system(sprintf("awk '/^# legend/{n++} END{print n+0}' %s", DATA)))
XMAX = T_max * XS

LMARGIN = 0.15
RMARGIN = 0.87
BMARGIN = 0.16
TMARGIN = 1.00
STACK_H = TMARGIN - BMARGIN
TOP_H = STACK_H * 0.56
BOT_T = BMARGIN + STACK_H - TOP_H
CB_X = 0.89
CB_W = 0.014

set multiplot
set lmargin at screen LMARGIN
set rmargin at screen RMARGIN
set bmargin at screen BOT_T
set tmargin at screen TMARGIN
set tics scale 0
set border 0 lw 1
set grid lw 1
set xrange [0:XMAX]
set xtics autofreq nomirror
set xlabel ""
set format x ""
set ylabel "H100s" offset -2.5,0
set yrange [0.5:8.5]
set ytics ("1" 1, "2" 2, "3" 3, "4" 4, "5" 5, "6" 6, "7" 7, "8" 8)
set ytics nomirror
set style fill solid 1.0 noborder
set palette gray
set palette negative
if (NHEAT > 0) {
  stats DATA index 5 using 5 name "P" nooutput
  PAD = (P_max > P_min ? 0.25 * (P_max - P_min) : 0.5)
  set cbrange [(P_min - PAD > 0 ? P_min - PAD : 0) : P_max + PAD]
  set cblabel "Price ($)" offset -0.1,0
  set format cb "%.1f"
  set cbtics nomirror offset -0.5,0 textcolor "black"
  # the bar ends 0.04 below the page top, so that its top tick label (centred on its end) is not cut off
  set colorbox vertical user origin screen CB_X, BMARGIN size screen CB_W, STACK_H - 0.04
} else {
  set cbrange [0:1]
  unset colorbox
}
set linetype 101 lc rgb purp_cb
set linetype 102 lc rgb gree_cb
set linetype 103 lc rgb blue_cb
set linetype 104 lc rgb yell_cb
reconfig_c = oran_cb
unset key
# heat map and move lines only where the run has them (fcfs has no operator prices), as gnuplot
# warns about an empty block
HEAT = (NHEAT > 0 ? "DATA index 5 using (XS*($3+$4)/2):2:(XS*($4-$3)/2):(0.5):5 with boxxyerror fc palette notitle," : "")
LINKS = (NLINK > 0 ? ", DATA index 6 using (XS*$2):3:(100 + $1) with lines lw 2 dt 2 lc variable notitle, DATA index 6 using (XS*$2):3:(100 + $1) with points pt 7 ps 0.6 lc variable notitle" : "")
plot @HEAT \
    DATA index 2 using (XS*($3+$4)/2):2:(XS*($4-$3)/2):(0.3):(100 + $5) with boxxyerror lc variable notitle, \
    DATA index 3 using (XS*($3+$4)/2):2:(XS*($4-$3)/2):(0.3) with boxxyerror lc rgb reconfig_c notitle @LINKS

unset colorbox
unset cblabel
set bmargin at screen BMARGIN
set tmargin at screen BOT_T
set key reverse inside bottom right horizontal opaque samplen 1.2 spacing 0.8 width -1
set xlabel "Time (min)" offset 0,0.9
set format x "%g"
set xtics nomirror scale 0 offset 0,0.4
set ylabel "Pwr Capacity" offset 0,0
# the paper's range, widened in steps of 0.05 where the trace leaves it
YLO = (U_MIN < 0.4 ? floor(U_MIN * 20) / 20.0 : 0.4)
YHI = (U_MAX > 0.75 ? ceil(U_MAX * 20) / 20.0 : 0.75)
set yrange [YLO:YHI]
set format y "%.2f"
set border 1
# every 0.1, without a label at the top of the range, where it would touch the row label above
set ytics YLO, 0.1, YHI - 0.01 nomirror
pdu_c(l) = (l eq "[1:4]" ? "#ce0882" : "#e95606")
plot \
    DATA index 0 using (XS*$1):3 with lines lw 2 lc rgb pdu_c(word(LABELS, 2)) title word(LABELS, 2)." PDU", \
    DATA index 0 using (XS*$1):2 with lines lw 2 lc rgb pdu_c(word(LABELS, 1)) title word(LABELS, 1)." PDU"
unset multiplot
set output

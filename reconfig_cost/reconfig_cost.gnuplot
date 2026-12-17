# Fig. mb_eq7_1: reconfiguration overhead. Style copied from the paper's figure script (mb_eq7_1_reconfCost.gp).
# usage: gnuplot -e "DATA='reconfig_cost.dat'; OUT='reconfig_cost.pdf'; XS='0 0.5 1 2 3'" reconfig_cost.gnuplot
# Boxes: LaissezCloud retention per seed at each overhead multiplier (block 0, series 1).
# FCFS and FCFS-P are in block 1 of the .dat and in the printed summary, not in the figure (as in the paper).
if (!exists("DATA")) DATA = "reconfig_cost.dat"
if (!exists("OUT")) OUT = "reconfig_cost.pdf"
if (!exists("XS")) XS = ""
set term pdfcairo font "Times,18" size 5in,2.5in
set output OUT
set border lc rgb "#808080" lw 2
set tics textcolor rgb "#000000"
oran_cb = "#f0c46b"

set border 1 lw 1
set tics out nomirror
set grid ytics
set key top right
set ytics scale 0

# the paper's x range, widened only if a multiplier lies outside it; one tick per multiplier
XHI = 3.2
if (words(XS) > 0) { do for [s in XS] { if (s+0 > XHI - 0.2) { XHI = s + 0.2 } } }
set xrange [-0.2:XHI]
set xtics ()
if (words(XS) > 0) { do for [s in XS] { set xtics add (s s+0) } } else { set xtics autofreq }
set mxtics 10

# box/whisker appearance
set style data boxplot
set style boxplot outliers pointtype 7
set pointsize 0.7
set boxwidth 0.06
set style fill solid 1.0 border lc rgb "black"

set ylabel "Norm Perf Retention"
set yrange [0.0:1.0]
set xlabel "Reconfiguration Overhead Multiplier"
set format x "%g"

# block 0 columns: series x rep perf reconfig other
# XS (from summarise.py --vars): multipliers with a LaissezCloud point; a boxplot of no point is an error
if (words(XS) > 0) {
plot for [s in XS] DATA index 0 using (($1==1 && abs($2-(s+0))<1e-9) ? $2 : 1/0):4 with boxplot lc rgb "black" fc rgb oran_cb notitle
} else {
plot NaN notitle
}
set output

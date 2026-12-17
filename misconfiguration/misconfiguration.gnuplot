# Fig. mb_eq9_1: tenant misconfiguration. Style copied from the paper's figure script (misconf_stacka.gp).
# usage: gnuplot -e "DATA='misconfiguration.dat'; OUT='misconfiguration.pdf'" misconfiguration.gnuplot
# Stacked bands: mean LaissezCloud retention ("Perf Achieved"), extra reconfiguration share and the
# remaining loss ("Suboptimal Placement") at each misestimation e in % (block 1, series 1); they sum to 1.
if (!exists("DATA")) DATA = "misconfiguration.dat"
if (!exists("OUT")) OUT = "misconfiguration.pdf"
set term pdfcairo font "Times,18" size 5in,2.5in
set output OUT
set border lc rgb "#808080" lw 2
set tics textcolor rgb "#000000"
purp_cb = "#33159e"; blue_cb = "#6d8ef7"; gree_cb = "#61d19b"

# the paper's x range, widened only if a point lies outside it
stats DATA index 1 using ($1==1 ? $2 : 1/0) name "X" nooutput
XLO = -20; XHI = 20
if (exists("X_min")) { if (X_min < XLO) { XLO = 4*floor(X_min/4.0) }; if (X_max > XHI) { XHI = 4*ceil(X_max/4.0) } }
set xrange [XLO:XHI]
set yrange [0:1.0]

set xtics 4
set xlabel "Reconfiguration Overhead Misconfiguration Offset (%)"
set ylabel "Norm Perf Retention"
set tics out nomirror
set key inside bottom right
# opaque: the key is drawn after the bands, on a white box; otherwise the green band covers its own entry
set key opaque
set border 1
set style fill solid 1.0 noborder

# block 1 columns: series x n mean median min max perf reconfig other
# a band needs two points; a partial result with a single point is drawn as one stacked bar
if (exists("X_records") && X_records == 1) {
set boxwidth 1.6; set key invert
plot DATA index 1 using ($1==1 ? $2 : 1/0):($8+$9+$10) with boxes fc rgb purp_cb title "Suboptimal Placement", \
     ""   index 1 using ($1==1 ? $2 : 1/0):($8+$9) with boxes fc rgb blue_cb title "Reconfig Overhead", \
     ""   index 1 using ($1==1 ? $2 : 1/0):8 with boxes fc rgb gree_cb title "Perf Achieved"
} else {
plot DATA index 1 using ($1==1 ? $2 : 1/0):(0):8 with filledcurves fc rgb gree_cb title "Perf Achieved", \
     ""   index 1 using ($1==1 ? $2 : 1/0):8:($8+$9) with filledcurves fc rgb blue_cb title "Reconfig Overhead", \
     ""   index 1 using ($1==1 ? $2 : 1/0):($8+$9):($8+$9+$10) with filledcurves fc rgb purp_cb title "Suboptimal Placement"
}
set output

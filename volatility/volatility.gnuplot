# Fig. mb_eq8_1: market volatility. Style copied from the paper's figure script (volati_stacka.gp).
# usage: gnuplot -e "DATA='volatility.dat'; OUT='volatility.pdf'; XS='..'; REF2=..; REF3=..; REF4=.." volatility.gnuplot
# Stacked bands: mean LaissezCloud retention ("Perf Achieved"), extra reconfiguration share and the
# remaining loss ("Suboptimal Placement") at each bid clip (block 1, series 1); they sum to 1.
# Lines: mean retention of the default market (no clip), FCFS and FCFS-P (REF4, REF2, REF3, from the
# same runs; a line is left out if its arm has no data).
if (!exists("DATA")) DATA = "volatility.dat"
if (!exists("OUT")) OUT = "volatility.pdf"
set term pdfcairo font "Times,18" size 5in,2.5in
set output OUT
set border lc rgb "#808080" lw 2
set tics textcolor rgb "#000000"
purp_cb = "#33159e"; blue_cb = "#6d8ef7"; gree_cb = "#61d19b"; oran_cb = "#f0c46b"
SYSX = "ours"

# the paper's x range, widened only if a clip lies outside it
if (!exists("XS")) XS = ""
XHI = 9
if (words(XS) > 0) { do for [s in XS] { if (s+0 > XHI) { XHI = ceil(s+0) } } }
set xrange [0.2:XHI]
set yrange [0:1.0]

set xtics 1
set xlabel "Allowed Bid Increase ($) Per Update"
set ylabel "Norm Perf Retention"
set tics out nomirror
set rmargin 8
# key at the bottom right as in the paper, or, if a reference line runs through it, in the lowest gap
# between the lines that holds it (KH = its height in graph units)
KH = 0.34
KTOP = 0.36
REFS = (exists("REF2") ? sprintf("%g ", REF2) : "").(exists("REF3") ? sprintf("%g ", REF3) : "").(exists("REF4") ? sprintf("%g ", REF4) : "")
nclear(t) = sum [i=1:words(REFS)] ((word(REFS, i) + 0 > t - KH - 0.02 && word(REFS, i) + 0 < t + 0.02) ? 0 : 1)
clear(t) = (words(REFS) == 0) ? 1 : (nclear(t) == words(REFS))
if (!clear(KTOP)) { KTOP = 0.98; do for [i=1:words(REFS)] { c = word(REFS, i) - 0.03; if (c >= 0.36 && c < KTOP && clear(c)) { KTOP = c } } }
set key at graph 0.98, graph KTOP right top
# opaque: the key is drawn after the bands, on a white box; otherwise a band drawn later covers its text
set key opaque
set border 1
set style fill solid 1.0 noborder

# Reference lines (from the runs' data)
if (exists("REF4")) { set arrow 11 from graph 0, first REF4 to graph 1, first REF4 nohead front lw 2 lc rgb oran_cb; set label 11 SYSX at graph 1.01, first REF4 left rotate by -10 front textcolor rgb "black" }
if (exists("REF2")) { set arrow 12 from graph 0, first REF2 to graph 1, first REF2 nohead front lw 2 lc rgb "black"; set label 12 "FCFS" at graph 1.01, first REF2 left rotate by -10 front textcolor rgb "black" }
if (exists("REF3")) { set arrow 13 from graph 0, first REF3 to graph 1, first REF3 nohead front lw 2 lc rgb "black"; set label 13 "FCFS-P" at graph 1.01, first REF3 left rotate by -10 front textcolor rgb "black" }

# block 1 columns: series x n mean median min max perf reconfig other
# a band needs two points; a partial result with a single clip is drawn as one stacked bar
if (words(XS) == 1) {
set boxwidth 0.3; set key invert
plot DATA index 1 using ($1==1 ? $2 : 1/0):($8+$9+$10) with boxes fc rgb purp_cb title "Suboptimal Placement", \
     ""   index 1 using ($1==1 ? $2 : 1/0):($8+$9) with boxes fc rgb blue_cb title "Reconfig Overhead", \
     ""   index 1 using ($1==1 ? $2 : 1/0):8 with boxes fc rgb gree_cb title "Perf Achieved"
} else { if (words(XS) > 1) {
plot DATA index 1 using ($1==1 ? $2 : 1/0):(0):8 with filledcurves fc rgb gree_cb title "Perf Achieved", \
     ""   index 1 using ($1==1 ? $2 : 1/0):8:($8+$9) with filledcurves fc rgb blue_cb title "Reconfig Overhead", \
     ""   index 1 using ($1==1 ? $2 : 1/0):($8+$9):($8+$9+$10) with filledcurves fc rgb purp_cb title "Suboptimal Placement"
} else {
plot NaN notitle
} }
set output

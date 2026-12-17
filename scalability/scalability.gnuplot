# Market scalability, laid out like the paper's Figure 11 (figures/eqs/mb/eq6/row_tputlat.gp):
# three panels (a) buy, (b) sell, (c) cancel; pool size on a log x axis, throughput (K req/s,
# blue squares, left axis) and mean latency (ms, green circles, right axis), both linear.
# The throughput range is the paper's (0-40 K req/s), larger if a value needs it; the latency
# range follows the data.
#   gnuplot -e "DATA='scalability.dat'; OUT='scalability.pdf'; PRESENT='1 1 1'" scalability.gnuplot
set term pdfcairo font "Times,18" size 5in,2.5in
set output OUT
if (!exists("PRESENT")) PRESENT = "1 1 1"

THR = "#6d8ef7"
LAT = "#61d19b"
GRID = "#d8d8d8"
LMARGIN = 0.11
RMARGIN = 0.88
BMARGIN = 0.23
TMARGIN = 0.87

stats DATA using ($2/1000.0) name "T" nooutput
stats DATA using 3 name "L" nooutput
YMIN = 0; YMAX = T_max > 40 ? 10*ceil(T_max/10.0) : 40; YTIC_STEP = YMAX > 40 ? 10 : 5
RAW = L_max/4.0; MAG = 10**floor(log10(RAW)); R = RAW/MAG
Y2TIC_STEP = MAG*(R <= 1 ? 1 : R <= 2 ? 2 : R <= 5 ? 5 : 10)
Y2MIN = 0; Y2MAX = Y2TIC_STEP*ceil(L_max/Y2TIC_STEP)

unset key
set border 11 lw 1.2
set border lc rgb "#808080"
set tics textcolor rgb "#000000"
set tics scale 0.5

set yrange  [YMIN:YMAX]
set y2range [Y2MIN:Y2MAX]

set logscale x 10
set xrange [1:20000]
set format x ""
set xtics ("1" 1, "" 10, "10^{2}" 100, "" 1000, "10^{4}" 10000) nomirror out scale 1.0,0.8
set mxtics 10
unset grid

set ytics YTIC_STEP textcolor rgb THR scale 0
set style line 1 lc rgb THR lw 2 pt 5 ps 1.0
set style line 2 lc rgb LAT lw 2 pt 7 ps 1.0

do for [y=YTIC_STEP:YMAX:YTIC_STEP] {
  screen_y = BMARGIN + (y - YMIN) * (TMARGIN - BMARGIN) / (YMAX - YMIN)
  set arrow y from screen LMARGIN, screen_y to screen RMARGIN, screen_y nohead back dt 2 lc rgb GRID lw 0.5
}

set multiplot layout 1,3 margins LMARGIN,RMARGIN,BMARGIN,TMARGIN spacing 0.04,0.0

names = "buy sell cancel"
panel(i) = (word(PRESENT, i+1) eq "1")
nodata(i) = sprintf("no %s data", word(names, i+1))

# (a) buy: left axis
set format y "%.0f"
set xlabel ""
set ylabel "Throughput (K req/s)" textcolor rgb THR
unset y2label
unset y2tics
set border 0 lw 1
set title "(a)" font "Times-Bold,18"
if (!panel(0)) { set label 99 nodata(0) at graph 0.5, graph 0.5 center font ",12" }
plot DATA index 0 using 1:($2/1000.0) axes x1y1 with linespoints ls 1, \
     ""   index 0 using 1:3 axes x1y2 with linespoints ls 2
unset label 99

# (b) sell
unset ylabel
unset ytics
unset y2label
unset y2tics
set xlabel "Cluster Size (log)"
set title "(b)" font "Times-Bold,18"
if (!panel(1)) { set label 99 nodata(1) at graph 0.5, graph 0.5 center font ",12" }
plot DATA index 1 using 1:($2/1000.0) axes x1y1 with linespoints ls 1, \
     ""   index 1 using 1:3 axes x1y2 with linespoints ls 2
unset label 99

# (c) cancel: right axis
set xlabel ""
set format y ""
set y2tics Y2TIC_STEP textcolor rgb LAT scale 0
set y2label "Latency (ms)" offset -0.8,0 textcolor rgb LAT
set title "(c)" font "Times-Bold,18"
if (!panel(2)) { set label 99 nodata(2) at graph 0.5, graph 0.5 center font ",12" }
plot DATA index 2 using 1:($2/1000.0) axes x1y1 with linespoints ls 1, \
     ""   index 2 using 1:3 axes x1y2 with linespoints ls 2
unset label 99

unset multiplot
unset arrow
set output

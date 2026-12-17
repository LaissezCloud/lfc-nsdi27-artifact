# Several runs, one row each, with the panels, axes and ranges of scalability.gnuplot (the paper's
# Figure 11). Reads scalability_parallel.{dat,runs} in the current directory (see summarize.py
# --compare) and writes scalability_parallel.pdf.
RUNS = system("tr ' \\n' '~ ' < scalability_parallel.runs")
N = words(RUNS)
set term pdfcairo font "Times,18" size 5in,(2.1*N + 0.7)
set output "scalability_parallel.pdf"

THR = "#6d8ef7"
LAT = "#61d19b"
H = 2.1*N + 0.7                                        # inches
top(r) = 1 - (2.1*(r-1) + 0.62)/H                      # of the panels of row r, screen
bot(r) = 1 - (2.1*r - 0.02)/H

unset key
set tics textcolor rgb "#000000"
set tics scale 0.5
stats "scalability_parallel.dat" using ($2/1000.0) nooutput
YMAX = STATS_max > 40 ? 10*ceil(STATS_max/10.0) : 40   # the paper's 40, more only if needed
stats "scalability_parallel.dat" using 3 name "L" nooutput
Y2MAX = L_max > 75 ? 25*ceil(L_max/25.0) : 75          # the paper's 75, more only if needed
set yrange [0:YMAX]
set y2range [0:Y2MAX]
set logscale x 10
set xrange [1:20000]
set xtics ("1" 1, "" 10, "10^{2}" 100, "" 1000, "10^{4}" 10000) nomirror out scale 1.0,0.8
set mxtics 10
set style line 1 lc rgb THR lw 2 pt 5 ps 0.8
set style line 2 lc rgb LAT lw 2 pt 7 ps 0.8
set border 0 lw 1

set multiplot
do for [r=1:N] {
  set tmargin at screen top(r)
  set bmargin at screen bot(r)
  set label 1 system("echo '".word(RUNS, r)."' | tr '~' ' '") at screen 0.495, screen top(r) + 0.42/H center
  if (r == N) { set label 2 "Cluster Size (log)" at screen 0.495, screen 0.12/H center }
  do for [i=0:2] {
    set lmargin at screen 0.11 + i*0.27
    set rmargin at screen 0.34 + i*0.27
    unset arrow
    do for [y=10:YMAX:10] { set arrow from graph 0, first y to graph 1, first y nohead back dt 2 lc rgb "#d8d8d8" lw 0.5 }
    set title word("(a) (b) (c)", i+1) font "Times-Bold,18" offset 0,-0.7
    set format x (r == N ? "%g" : "")
    if (r == N) {
      set xtics ("1" 1, "" 10, "10^{2}" 100, "" 1000, "10^{4}" 10000) nomirror out scale 1.0,0.8
    } else {
      set xtics ("" 1, "" 10, "" 100, "" 1000, "" 10000) nomirror out scale 1.0,0.8
    }
    if (i == 0) {
      set ytics 10 textcolor rgb THR scale 0 nomirror
      set ylabel "Throughput (K req/s)" font ",14" textcolor rgb THR
    } else { unset ytics; unset ylabel }
    if (i == 2) {
      set y2tics 25 textcolor rgb LAT scale 0
      set y2label "Latency (ms)" offset -0.8,0 textcolor rgb LAT
    } else { unset y2tics; unset y2label }
    plot "scalability_parallel.dat" index (3*(r-1) + i) using 1:($2/1000.0) axes x1y1 with linespoints ls 1, \
         ""                         index (3*(r-1) + i) using 1:3 axes x1y2 with linespoints ls 2
    unset label 1
    unset label 2
  }
}
unset multiplot
set output

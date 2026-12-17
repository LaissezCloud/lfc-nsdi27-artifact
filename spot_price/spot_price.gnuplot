# Fig. mb_eq10_1: sensitivity to the spot price. Style copied from the paper's figure script.
# usage: gnuplot -e "DATA='spot_price.dat'; OUT='spot_price.pdf'" spot_price.gnuplot
# Left: performance retention, right: operator revenue (sum of tenant spend).
# Points: mean over 5 runs, bars: min..max. Purple line: FCFS at list price (mean of its 5 runs).
if (!exists("DATA")) DATA = "spot_price.dat"
if (!exists("OUT")) OUT = "spot_price.pdf"
set term pdfcairo font "Times,18" size 5in,2.5in
set output OUT
set border lc rgb "#808080" lw 2
set tics textcolor rgb "#000000"
purp_cb = "#33159e"; blue_cb = "#6d8ef7"; oran_cb = "#f0c46b"
SYSX = "ours"

# (no FCFS line if the data has no fcfs arm)
stats DATA using ($1==0 && $2==-1 ? $4 : 1/0) name "FCFSR" nooutput
stats DATA using ($1==0 && $2==-1 ? $5 : 1/0) name "FCFSV" nooutput
# revenue axis: the paper's [0:6000], widened only if a bar or the FCFS line lies above it
stats DATA using ($1==1 ? $9 : 1/0) name "REV" nooutput
VHI = 6000
if (exists("REV_max") && REV_max > VHI) { VHI = 1000*ceil(REV_max/1000.0) }
if (exists("FCFSV_mean") && FCFSV_mean > VHI) { VHI = 1000*ceil(FCFSV_mean/1000.0) }
VSTEP = VHI <= 8000 ? 1000 : (VHI <= 20000 ? 2000 : 10000)
VHI = VSTEP*ceil(VHI/(VSTEP*1.0))

set border 1
set tics out nomirror
set ytics nomirror scale 0
set grid ytics lw 0.5
set bars 1.2
set pointsize 0.8
set xlabel "Spot Price Discount (%)"
set xrange [0.04:0.56]
set xtics ("90" 0.10, "80" 0.20, "65" 0.35, "50" 0.50)
dx = 0.012
# block 1 columns: block spot series ret_mean ret_min ret_max rev_mean rev_min rev_max n
set multiplot layout 1,2
set ylabel "Norm Perf Retention"
set yrange [0:1.0]
set ytics 0.2
set format y "%.1f"
unset key
if (exists("FCFSR_mean")) set arrow 11 from graph 0, first FCFSR_mean to graph 1, first FCFSR_mean nohead front lw 2 lc rgb purp_cb
plot \
  DATA using ( ($1==1 && $3==1) ? $2-dx : 1/0 ):4:5:6 with yerrorbars pt 7 lw 2 lc rgb oran_cb notitle, \
  "" using ( ($1==1 && $3==3) ? $2+dx : 1/0 ):4:5:6 with yerrorbars pt 5 lw 2 lc rgb blue_cb notitle
unset arrow 11
set ylabel "Operator Revenue ($)"
set yrange [0:VHI]
set ytics VSTEP
set format y "%.0f"
if (VHI > 6000) { set key center left samplen 1.2 spacing 1.1 } else { set key bottom left samplen 1.2 spacing 1.1 }
if (exists("FCFSV_mean")) set arrow 12 from graph 0, first FCFSV_mean to graph 1, first FCFSV_mean nohead front lw 2 lc rgb purp_cb
plot \
  DATA using ( ($1==1 && $3==1) ? $2-dx : 1/0 ):7:8:9 with yerrorbars pt 7 lw 2 lc rgb oran_cb title SYSX, \
  "" using ( ($1==1 && $3==3) ? $2+dx : 1/0 ):7:8:9 with yerrorbars pt 5 lw 2 lc rgb blue_cb title "FCFS-P", \
  NaN with lines lw 2 lc rgb purp_cb title "FCFS"
unset multiplot
set output

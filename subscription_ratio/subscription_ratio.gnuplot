# Fig. eq1_2: performance retention vs. oversubscription ratio (box plots over the seeds).
# Style copied from the paper's figure script (varyDemand_boxp.gp).
# usage: gnuplot -e "DATA='subscription_ratio.dat'; OUT='subscription_ratio.pdf'" subscription_ratio.gnuplot
# Tick labels are the runs' need/supply ratios (run_metadata ratio_value, block 1 of the .dat;
# plot.sh passes them as TG = groups, TR = ratios).
if (!exists("DATA")) DATA = "subscription_ratio.dat"
if (!exists("OUT")) OUT = "subscription_ratio.pdf"
set term pdfcairo font "Times,18" size 5in,2.5in
set output OUT
set border lc rgb "#808080" lw 2
set tics textcolor rgb "#000000"
purp_cb = "#33159e"; blue_cb = "#6d8ef7"; oran_cb = "#f0c46b"; gray_cb = "#bdbdbd"
SYSX = "ours"

set ylabel "Norm Perf Retention"
set yrange [0:*]
set ytics 0.1
set format y "%.1f"
set xlabel "Need / Supply"
set xrange [0.4:3.6]
set xtics ()
if (exists("TG") && exists("TR")) { do for [i=1:words(TG)] { set xtics add (word(TR, i) word(TG, i)+0) } } else { set xtics 1 }
set tics in
set border 1
set xtics nomirror
set ytics nomirror scale 0
set grid ytics lw 0.5
set style boxplot outliers pointtype 7
set style fill solid 1.0 border rgb "black"
set boxwidth 0.19
set bars 0.40
set key bottom left Left inside reverse
dx = 0.21
# block 0 columns: block group series value; series 1 LaissezCloud, 2 FCFS, 3 FCFS-P, 4 FCFS-spot
# CELLS lists the (group, series) cells that have data as "<group><series>" words (plot.sh sets it
# from block 1), so that partial results plot too.
if (!exists("CELLS")) CELLS = "11 12 13 21 22 23 31 32 33"
G(c) = int(c) / 10
S(c) = int(c) % 10
col(s) = (s == 1) ? oran_cb : ((s == 2) ? purp_cb : ((s == 3) ? blue_cb : gray_cb))
plot \
  for [c in CELLS] DATA using ( ($1==0 && $2==G(c) && $3==S(c)) ? G(c)+(S(c)-2.5)*dx : 1/0 ):( $4 ) \
      with boxplot lc rgb "black" fc rgb col(S(c)) notitle, \
  keyentry with boxes lc rgb "black" fc rgb oran_cb title SYSX, \
  keyentry with boxes lc rgb "black" fc rgb purp_cb title "FCFS", \
  keyentry with boxes lc rgb "black" fc rgb blue_cb title "FCFS-P", \
  keyentry with boxes lc rgb "black" fc rgb gray_cb title "FCFS-spot"
set output

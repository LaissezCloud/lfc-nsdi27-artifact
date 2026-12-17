# Fig. eq2_2: tenant cost vs. performance retention of the inference tenant. Style of the
# paper's figure script (costEff_pareto.gp). Each point is the mean over the seeds, bars are
# the 95% confidence intervals of spend (x) and retention (y).
# usage: gnuplot -e "DATA='cost_efficiency.dat'; OUT='cost_efficiency.pdf'" cost_efficiency.gnuplot
if (!exists("DATA")) DATA = "cost_efficiency.dat"
if (!exists("OUT")) OUT = "cost_efficiency.pdf"
set term pdfcairo font "Times,18" size 5in,2.5in
set output OUT
set border lc rgb "#808080" lw 2
set tics textcolor rgb "#000000"
purp_cb = "#33159e"; blue_cb = "#6d8ef7"; oran_cb = "#f0c46b"
SYSX = "ours"
# the paper's x range, widened only if a point (with its bar) lies outside it
stats DATA index 0 using 3 name "X" nooutput
if (exists("X_max") && X_max > 3500) { set xrange [0:*] } else { set xrange [0:3500] }
XR = (exists("X_max") && X_max > 3500) ? ceil(X_max / 1000.0) * 1000 : 3500
set xlabel "Tenant Cost ($)"
set ylabel "Norm Perf Retention"
set yrange [0:1.05]
set grid
set border 1
set tics out nomirror
set ytics scale 0
set key right bottom
set datafile commentschars "#"
set style line 1 lc rgb purp_cb pt 7  ps 0.7
set style line 3 lc rgb blue_cb pt 7  ps 0.7
set style line 4 lc rgb oran_cb pt 15 ps 1.0
# Budget labels: each label starts right of its point's spend bar (x_hi), at the point's height; labels that
# would overlap each other or another budget point are then pushed apart vertically, and a label moved away
# from its point gets a thin line to it. Sizes in inches, measured on the output: GW x GH plot area, a digit CW wide, a label LH high (Times 18pt).
GW = 4.0; GH = 1.64; CW = 0.085; LH = 0.15; YR = 1.05
LBL = ""
stats DATA index 0 using (LBL = LBL . (($7 == 4 && strcol(8) ne "-") ? sprintf("%.6g %.6g %.6g %s ", $1, $3, $4, strcol(8)) : ""), 0) name "L" nooutput
NL = words(LBL) / 4
if (NL > 0) {
  array PXI[NL]; array PYI[NL]; array LX[NL]; array LY[NL]; array LW[NL]
  do for [i=1:NL] {
    PXI[i] = word(LBL, 4*i-3) / XR * GW; PYI[i] = word(LBL, 4*i-1) / YR * GH
    LX[i] = (word(LBL, 4*i-2) / XR * GW > PXI[i] + 0.05 ? word(LBL, 4*i-2) / XR * GW : PXI[i] + 0.05) + 0.04
    LY[i] = PYI[i]; LW[i] = strlen(word(LBL, 4*i)) * CW
    if (LX[i] + LW[i] > GW) { LX[i] = PXI[i] - 0.07 - LW[i] }   # no room right of the plot: left of the point
  }
  do for [pass=1:60] { do for [i=1:NL] { do for [j=1:NL] { if (i < j) {
    if (LX[i] < LX[j] + LW[j] + 0.02 && LX[j] < LX[i] + LW[i] + 0.02 && abs(LY[i] - LY[j]) < LH) {
      d = (LH - abs(LY[i] - LY[j])) / 2 + 0.002
      if (LY[i] > LY[j] || (LY[i] == LY[j] && PYI[i] >= PYI[j])) { LY[i] = LY[i] + d; LY[j] = LY[j] - d } else { LY[i] = LY[i] - d; LY[j] = LY[j] + d }
    } } }
    # a label also keeps clear of the other budget points (marker about 0.1 in)
    do for [k=1:NL] { if (k != i && LX[i] < PXI[k] + 0.05 && PXI[k] - 0.05 < LX[i] + LW[i] && abs(LY[i] - PYI[k]) < (LH + 0.1) / 2) {
      LY[i] = LY[i] + ((LY[i] >= PYI[k]) ? 1 : -1) * ((LH + 0.1) / 2 - abs(LY[i] - PYI[k]) + 0.002)
    } } } }
  do for [i=1:NL] {
    set label 100 + i word(LBL, 4*i) at first LX[i] / GW * XR, first LY[i] / GH * YR left front tc rgb oran_cb
    if (abs(LY[i] - PYI[i]) > 0.06) {
      set arrow 100 + i from first PXI[i] / GW * XR, first PYI[i] / GH * YR to first (LX[i] - 0.01) / GW * XR, first LY[i] / GH * YR nohead lw 0.5 lc rgb oran_cb front
    }
  }
}
# block 0 columns: x x_lo x_hi retention ret_lo ret_hi category label (1 spot, 3 ondemand, 4 budget)
plot \
  DATA index 0 using 1:( $7==1 ? $4 : 1/0 ):2:3:5:6 with xyerrorbars ls 1 notitle, \
  DATA index 0 using 1:( $7==3 ? $4 : 1/0 ):2:3:5:6 with xyerrorbars ls 3 notitle, \
  DATA index 0 using 1:( $7==4 ? $4 : 1/0 ):2:3:5:6 with xyerrorbars ls 4 notitle, \
  keyentry with points ls 1 title "Spot", \
  keyentry with points ls 3 title "On Demand", \
  keyentry with points ls 4 title SYSX
set output

# One price_response unit in the layout of the paper's figure (cheap_hmaptrace.gp): node prices
# as a grey heat map (darker = dearer), the tenants' holdings on top (orange: reconfiguration),
# dashed lines where a tenant moves to another node.
#   gnuplot -e "DATA='x.dat'; OUT='x.pdf'; COMMON='harness/plots/common.gnuplot'" timeline.gnuplot
load COMMON
set term pdfcairo font "Times,18" size 5in,2.6in noenhanced
set output OUT

# x: wall-clock seconds since the first price snapshot (index 3 ends at the last holding)
stats DATA index 3 using 4 name "T" nooutput
stats DATA index 3 using 5 name "P" nooutput
NLINK = int(system(sprintf("awk '/^# index 4/{f=1;next} f && NF==3 && $2 >= 0 {n++} END{print n+0}' %s", DATA)))
NT = int(system(sprintf("awk '/^# legend/{n++} END{print n+0}' %s", DATA)))
legend(i) = system(sprintf("awk '$2==\"legend\" && $3==%d {$1=$2=$3=\"\"; sub(/^ +/, \"\"); print}' %s", i, DATA))

set title ""
set xlabel "Time (s)" offset 0,0.5
set ylabel ""
LMARGIN = 0.15
RMARGIN = 0.99
set lmargin at screen LMARGIN
set rmargin at screen RMARGIN
set xrange [0:T_max]
set xtics autofreq nomirror
set format x "%g"

# y: H100s below A100s, as in the paper (summarize.py: A100_0001..2 = 1..2, H100_0001..2 = 3..4)
ymap(y) = (y <= 2 ? y + 2 : y - 2)
set yrange [0.5:4.5]
set ytics ("H100.1" 1, "H100.2" 2, "A100.1" 3, "A100.2" 4)
set ytics nomirror scale 0
set border 1 lw 2
set tics out
set grid xtics lw 1
set style fill solid 1.0 noborder

set palette gray
set palette negative
PAD = (P_max > P_min ? 0.25 * (P_max - P_min) : 0.5)
set cbrange [(P_min - PAD > 0 ? P_min - PAD : 0) : P_max + PAD]
set cblabel "Price ($)" offset 0,0.8 textcolor rgb "#000000"
set format cb "%.1f"
set cbtics scale 0.5 textcolor rgb "#000000"
set colorbox horizontal user origin screen LMARGIN, 0.19 size screen (RMARGIN-LMARGIN), 0.028
set bmargin at screen 0.44
set tmargin at screen 0.84

set linetype 101 lc rgb purp_cb
set linetype 102 lc rgb gree_cb
set linetype 103 lc rgb blue_cb
set linetype 104 lc rgb "#ce0882"
reconfig_c = oran_cb

# the key sits above the plot: with four nodes there is no free corner as in the paper
set key outside top center horizontal maxrows (NT + 1 <= 3 ? 1 : 2) samplen 1 width -1 font ",14"
# move lines only where a tenant moved (gnuplot warns about an empty block)
LINKS = (NLINK > 0 ? ", DATA index 4 using 2:(ymap($3)):(100 + $1) with lines lw 2 dt 2 lc variable notitle, DATA index 4 using 2:(ymap($3)):(100 + $1) with points pt 7 ps 0.6 lc variable notitle" : "")
plot \
    DATA index 3 using (($3+$4)/2):(ymap($2)):(($4-$3)/2):(0.5):5 with boxxyerror fc palette notitle, \
    DATA index 1 using (($3+$4)/2):(ymap($2)):(($4-$3)/2):(0.3):(100 + $5) with boxxyerror lc variable notitle, \
    for [i=1:NT] NaN with boxes lc (100 + i) title legend(i), \
    DATA index 2 using (($3+$4)/2):(ymap($2)):(($4-$3)/2):(0.3) with boxxyerror lc rgb reconfig_c title "Reconfig Overhead" @LINKS
set output

package fsms

import (
	"bytes"
	"compress/gzip"
	"testing"
	"time"

	PD "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim/telemetry-fwks/powerdata"
)

func TestPowerTraceTimeIsMicroseconds(t *testing.T) {
	if got := powerTraceTime(2266 * time.Second); got != 2266000000 {
		t.Fatalf("powerTraceTime(2266s) = %d, want 2266000000 (us)", got)
	}
	if got := powerTraceTime(-time.Second); got != 0 {
		t.Fatalf("negative offset -> %d", got)
	}
}

// Replay at offset 2266 s + 2 s/tick must read the row at that trace second,
// not 1000x further in.
func TestReplayReadsTraceSecond(t *testing.T) {
	csv := "time,cell,pdu,measured_power_util,production_power_util,bad_measurement_data,bad_production_power_data\n" +
		"2100000000,a,pdu6,0.10,0.6,false,false\n" +
		"2400000000,a,pdu6,0.20,0.6,false,false\n" +
		"2700000000,a,pdu6,0.30,0.6,false,false\n" +
		"9000000000,a,pdu6,0.90,0.6,false,false\n"
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	zw.Write([]byte(csv))
	zw.Close()
	tbl, err := PD.LoadCSVFromReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	for tick, want := range map[int]float64{0: 0.20, 100: 0.30} {
		d := 2266*time.Second + time.Duration(tick)*2*time.Second
		if got := tbl.FirstAfter(powerTraceTime(d)).Measured; got != want {
			t.Fatalf("tick %d: measured %v, want %v", tick, got, want)
		}
	}
}

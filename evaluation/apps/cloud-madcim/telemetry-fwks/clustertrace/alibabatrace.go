// https://github.com/alibaba/clusterdata/raw/refs/heads/master/cluster-trace-v2026-spot-gpu/job_info_df.csv
package alibaba26cluster

import (
	"encoding/csv"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Row holds one line from the CSV
type Row struct {
	StartTime  uint64
	FinishTime uint64
	NodeType   string
	JobType    string
}

// Table allows quick lookup by time
type Table struct {
	ByTime map[uint64]Row
	Rows   []Row
}

func LoadCSVFromReader(in io.Reader) (*Table, error) {
	r := csv.NewReader(in)

	// parse header to find column indices
	header, err := r.Read()
	if err != nil {
		return nil, err
	}
	col := map[string]int{}
	for i, name := range header {
		col[name] = i
	}

	tbl := &Table{ByTime: make(map[uint64]Row)}
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		st, _ := strconv.ParseFloat(strings.TrimSpace(rec[col["submit_time"]]), 64)
		ft, _ := strconv.ParseFloat(strings.TrimSpace(rec[col["duration"]]), 64)
		ft = ft + st

		st_int := uint64(math.Round(st))
		ft_int := uint64(math.Round(ft))
		mach := rec[col["gpu_model"]]
		jt := rec[col["job_type"]]

		row := Row{StartTime: st_int, FinishTime: ft_int, NodeType: mach, JobType: jt}
		//fmt.Printf("Adding Row: %s:%d, %s:%d, %s, %s\n", rec[col["submit_time"]],st_int, rec[col["duration"]],ft_int, mach, jt)
		tbl.ByTime[st_int] = row
		tbl.Rows = append(tbl.Rows, row)
	}
	return tbl, nil
}

// LoadCSV downloads and parses the CSV into a Table.
func LoadCSV(url string) (*Table, error) {
	return LoadCSVFromURL(url)
}

func LoadCSVFromURL(url string) (*Table, error) {
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return LoadCSVFromReader(resp.Body)
}

func LoadCSVFromPath(csvPath string) (*Table, error) {
	f, err := os.Open(csvPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return LoadCSVFromReader(f)
}

// ByTime returns the row for an exact time if present.
func (t *Table) RowByTime(ts uint64) (Row, bool) {
	row, ok := t.ByTime[ts]
	return row, ok
}

func (t *Table) CongestionBetween(start, end time.Time) map[string]float64 {
	s := uint64(start.Unix())
	e := uint64(end.Unix())
	if e < s {
		s, e = e, s
	}

	out := make(map[string]float64)
	for _, r := range t.Rows {
		tsst := r.StartTime
		tsft := r.FinishTime
		conges_amt := float64(0)
		if r.JobType == "HP" {
			conges_amt = 0.1
		} // Trace(tbl) Specific Scaling Factor
		if r.JobType == "Spot" {
			conges_amt = 0.03
		} // Trace(tbl) Specific Scaling Factor
		if tsst >= s && tsst < e { // new job started, add to congestion
			out[r.NodeType] = out[r.NodeType] + conges_amt
		}
		if tsft >= s && tsft < e { // job ended, remove from congestion
			out[r.NodeType] = out[r.NodeType] - conges_amt
		}
	}
	return out
}

const Default2026SpotGPUURL = "https://github.com/alibaba/clusterdata/raw/refs/heads/master/cluster-trace-v2026-spot-gpu/job_info_df.csv"

func Load2026SpotGPU() (*Table, error) {
	return Load2026SpotGPUFromURL(Default2026SpotGPUURL)
}

func Load2026SpotGPUFromURL(url string) (*Table, error) {
	return LoadCSVFromURL(url)
}

func Load2026SpotGPUFromPath(csvPath string) (*Table, error) {
	return LoadCSVFromPath(csvPath)
}

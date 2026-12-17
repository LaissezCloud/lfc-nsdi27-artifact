package google2019power

import (
	"compress/gzip"
	"encoding/csv"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
)

// Row holds one line from the CSV
type Row struct {
	Time       uint64
	Measured   float64
	Production float64
}

// Table allows quick lookup by time
type Table struct {
	ByTime map[uint64]Row
	Rows   []Row
}

func LoadCSVFromReader(r io.Reader) (*Table, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	reader := csv.NewReader(gz)

	// parse header to find column indices
	header, err := reader.Read()
	if err != nil {
		return nil, err
	}
	col := map[string]int{}
	for i, name := range header {
		col[name] = i
	}

	tbl := &Table{ByTime: make(map[uint64]Row)}
	for {
		rec, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		t, _ := strconv.ParseUint(rec[col["time"]], 10, 64)
		meas, _ := strconv.ParseFloat(rec[col["measured_power_util"]], 64)
		prod, _ := strconv.ParseFloat(rec[col["production_power_util"]], 64)

		row := Row{Time: t, Measured: meas, Production: prod}
		tbl.ByTime[t] = row
		tbl.Rows = append(tbl.Rows, row)
	}
	sort.Slice(tbl.Rows, func(i, j int) bool {
		return tbl.Rows[i].Time < tbl.Rows[j].Time
	})

	return tbl, nil
}

// LoadCSV downloads and parses the CSV.gz into a Table.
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

func (t *Table) FirstAfter(now uint64) Row {
	var retval Row
	loopedNow := now % t.Rows[len(t.Rows)-1].Time
	for _, r := range t.Rows {
		if r.Time > loopedNow {
			//fmt.Printf("First time after %d, is %d : measured %f\n", loopedNow, r.Time, r.Measured)
			return r
		}
		retval = r
	}
	return retval
}

var DefaultPowerCSVURLs = []string{
	"https://storage.googleapis.com/powerdata_2019/cellc_pdu40.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu44.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cella_pdu7.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cella_pdu8.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cella_pdu9.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellb_pdu11.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellb_pdu12.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellb_pdu13.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellb_pdu14.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellb_pdu15.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellc_pdu38.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellc_pdu39.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cella_pdu10.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellc_pdu41.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellc_pdu42.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellc_pdu43.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celld_pdu32.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celld_pdu33.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celld_pdu34.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celld_pdu35.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celld_pdu36.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celld_pdu37.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celle_pdu26.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celle_pdu27.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celle_pdu28.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celle_pdu29.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celle_pdu30.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/celle_pdu31.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu16.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu17.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu18.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu19.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu20.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu21.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu22.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu23.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu24.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellf_pdu25.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellg_pdu1.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellg_pdu2.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellg_pdu3.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellg_pdu4.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellg_pdu5.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cella_pdu6.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu45.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu46.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu47.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu48.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu49.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu50.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu51.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu52.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu53.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu54.csv.gz",
	"https://storage.googleapis.com/powerdata_2019/cellh_pdu55.csv.gz",
}

func LoadPowerCSVs() ([]Table, error) {
	return LoadPowerCSVsFromURLs(DefaultPowerCSVURLs)
}

func LoadPowerCSVsFromURLs(urls []string) ([]Table, error) {
	var tables []Table
	for _, u := range urls {
		tbl, err := LoadCSVFromURL(u)
		if err != nil {
			return nil, err
		}
		tables = append(tables, *tbl)
	}
	return tables, nil
}

func LoadPowerCSVsFromDir(cacheDir string) ([]Table, error) {
	var tables []Table
	for _, u := range DefaultPowerCSVURLs {
		tbl, err := LoadCSVFromPath(filepath.Join(cacheDir, path.Base(u)))
		if err != nil {
			return nil, err
		}
		tables = append(tables, *tbl)
	}
	return tables, nil
}

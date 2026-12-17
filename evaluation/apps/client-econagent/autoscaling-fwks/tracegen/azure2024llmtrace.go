package tracegen

import (
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

const tsLayout = "2006-01-02 15:04:05.000000-07:00"

type Row struct {
	Stamp           time.Time // parsed TIMESTAMP (UTC in your sample)
	StampRaw        string
	ContextTokens   uint64
	GeneratedTokens uint64
}

type Table struct {
	rows       []Row
	byRaw      map[string]int // exact string match
	byUnixNano map[int64]int  // time.Time key (UnixNano)
}

// LoadAzureLLMCSVFromReader parses an Azure LLM trace CSV from any reader.
func LoadAzureLLMCSVFromReader(reader io.Reader, seekTo int) (*Table, error) {
	r := csv.NewReader(reader)
	r.ReuseRecord = true

	// header → find columns by name
	header, err := r.Read()
	if err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}
	col := map[string]int{}
	for i, h := range header {
		col[h] = i
	}
	req := []string{"TIMESTAMP", "ContextTokens", "GeneratedTokens"}
	for _, k := range req {
		if _, ok := col[k]; !ok {
			return nil, fmt.Errorf("missing required column %q", k)
		}
	}

	var rows []Row
	byRaw := make(map[string]int, 1<<16)
	byUnix := make(map[int64]int, 1<<16)

	rowCount := 0
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read row: %w", err)
		}

		rowCount++
		if rowCount <= seekTo {
			continue
		}

		tsStr := rec[col["TIMESTAMP"]]
		t, err := time.Parse(tsLayout, tsStr)
		if err != nil {
			return nil, fmt.Errorf("parse timestamp %q: %w", tsStr, err)
		}

		ctxTok, err := strconv.ParseUint(rec[col["ContextTokens"]], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse ContextTokens %q: %w", rec[col["ContextTokens"]], err)
		}
		genTok, err := strconv.ParseUint(rec[col["GeneratedTokens"]], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse GeneratedTokens %q: %w", rec[col["GeneratedTokens"]], err)
		}

		idx := len(rows)
		rows = append(rows, Row{
			Stamp:           t,
			StampRaw:        tsStr,
			ContextTokens:   ctxTok,
			GeneratedTokens: genTok,
		})
		byRaw[tsStr] = idx
		byUnix[t.UnixNano()] = idx
		if idx >= 10000 {
			break
		}
	}

	return &Table{rows: rows, byRaw: byRaw, byUnixNano: byUnix}, nil
}

// LoadAzureLLMCSVFromURL fetches the public Azure CSV and builds indexes.
func LoadAzureLLMCSVFromURL(url string, seekTo int) (*Table, error) {
	resp, err := http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("get: %w", err)
	}
	defer resp.Body.Close()

	return LoadAzureLLMCSVFromReader(resp.Body, seekTo)
}

// LoadAzureLLMCSVFromPath reads a local Azure trace CSV and builds indexes.
func LoadAzureLLMCSVFromPath(path string, seekTo int) (*Table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	return LoadAzureLLMCSVFromReader(f, seekTo)
}

// LoadAzureLLMCSV is kept for backward compatibility and treats its argument as a URL.
func LoadAzureLLMCSV(url string, seekTo int) (*Table, error) {
	return LoadAzureLLMCSVFromURL(url, seekTo)
}

// ByTimestampRaw — exact match on the TIMESTAMP string from the CSV.
func (t *Table) ByTimestampRaw(ts string) (Row, bool) {
	i, ok := t.byRaw[ts]
	if !ok {
		return Row{}, false
	}
	return t.rows[i], true
}

// ByTime — exact match on parsed time.
func (t *Table) ByTime(stamp time.Time) (Row, bool) {
	i, ok := t.byUnixNano[stamp.UnixNano()]
	if !ok {
		return Row{}, false
	}
	return t.rows[i], true
}

func (t *Table) ByIdx(idx int) (Row, bool) {
	return t.rows[idx], true
}

func (t *Table) Between(start, end time.Time) []Row {
	s := start.UnixNano()
	e := end.UnixNano()
	if e < s {
		s, e = e, s
	}

	out := make([]Row, 0)
	for _, r := range t.rows {
		ts := r.Stamp.UnixNano()
		if ts < s {
			continue // not reached start yet
		}
		if ts > e {
			break // passed the end
		}
		out = append(out, r)
	}
	return out
}

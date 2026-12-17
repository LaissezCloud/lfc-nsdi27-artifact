package fsms

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type NodeInfo struct {
	Span       trace.Span
	ScaleOutID int
	ScaleUpID  int
	SocketID   int
	NumaID     int
}

type Cluster struct {
	nodes map[string]NodeInfo
	next  struct {
		scaleOut int
		scaleUp  int
		socket   int
		numa     int
	}
}

func (c *Cluster) nextScaleOut() int { id := c.next.scaleOut; c.next.scaleOut++; return id }
func (c *Cluster) nextScaleUp() int  { id := c.next.scaleUp; c.next.scaleUp++; return id }
func (c *Cluster) nextSocket() int   { id := c.next.socket; c.next.socket++; return id }
func (c *Cluster) nextNuma() int     { id := c.next.numa; c.next.numa++; return id }

type Simulator interface {
	Profiled_marginal_util_availability(EA.NodeSpec, string) (base_val float64, new_val float64)
	Profiled_marginal_util_tput(EA.NodeSpec, string) (base_val float64, new_val float64)

	// Checkpointing Helpers
	Time_till_next_checkpoint(EA.NodeSpec) float64
	Time_since_last_checkpoint(EA.NodeSpec) float64

	// Redundancy Helpers
	In_redundant_buffer_zone(EA.NodeSpec) bool

	// General Helpers
	Cold_start_time(EA.NodeSpec) float64 // in minutes
}

func PrintJobStats(st int64, et int64, wd float64, slop bool, slor float64) {
	PrintJobStatsWithDetails(st, et, wd, slop, slor, nil)
}

func PrintJobStatsWithDetails(st int64, et int64, wd float64, slop bool, slor float64, details map[string]any) {
	jobStats := map[string]any{
		"start_time": st,
		"exec_time":  et,
		"work_done":  wd,
		"slo_pass":   slop,
		"slo_rate":   slor,
	}
	for key, value := range details {
		jobStats[key] = value
	}
	out, err := json.Marshal(jobStats)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(out))
}

type OrderBooksRequestItem struct {
	Locality string `json:"locality"`
	RelTo    string `json:"relTo"`
}

type GrowRequestItem struct {
	NodeType string `json:"NodeType"`
	Locality string `json:"locality"`
	RelTo    string `json:"relTo"`
}

type ShrinkRequestItem struct {
	NodeType string `json:"NodeType"`
	// Note: omitted in JSON for shrink; add fields here if your server *requires*
	// empty strings instead of omission: `json:"locality"` / `json:"relTo"`.
	Locality string `json:"locality,omitempty"`
	RelTo    string `json:"relTo,omitempty"`
}

type EAClient struct {
	BaseURL             string // e.g. "http://localhost:8080"
	PASSTHROUGH_BaseURL string
	HTTP                *http.Client // optional; if nil, a sane default is used
}

func NewEAClient(baseURL string) *EAClient {
	return &EAClient{
		BaseURL:             baseURL,
		PASSTHROUGH_BaseURL: "http://exchange_app:4000",
		HTTP: &http.Client{
			Timeout:   30 * time.Second,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		},
	}
}

func (c *EAClient) GetBooks(ctx context.Context, nodeType, locality, relTo string) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "get_books",
		trace.WithAttributes(
			attribute.String("instrument", nodeType),
			attribute.String("locality", locality),
			attribute.String("relTo", relTo),
		),
	)
	defer span.End()
	payload := OrderBooksRequestItem{
		Locality: locality,
		RelTo:    relTo,
	}
	return c.PASSTHROUGH_getJSON(rctx, "/order-books/"+nodeType, payload)
}

func (c *EAClient) Grow(ctx context.Context, nodeType, locality, relTo string) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "grow",
		trace.WithAttributes(
			attribute.String("instrument", nodeType),
			attribute.String("locality", locality),
			attribute.String("relTo", relTo),
		),
	)
	defer span.End()
	payload := []GrowRequestItem{{
		NodeType: nodeType,
		Locality: locality,
		RelTo:    relTo,
	}}
	return c.postJSON(rctx, "/grow", payload)
}

func (c *EAClient) Shrink(ctx context.Context, nodeType string) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "shrink",
		trace.WithAttributes(
			attribute.String("instrument", nodeType),
		),
	)
	defer span.End()
	log.Printf("[simulator] shrinking node: %s", nodeType)
	payload := []ShrinkRequestItem{{
		NodeType: nodeType,
	}}
	return c.postJSON(rctx, "/shrink", payload)
}

func (c *EAClient) CancelOpenOrders(ctx context.Context) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "coo")
	defer span.End()
	log.Printf("[simulator] cancelling open orders:")
	return c.postJSON(rctx, "/coo", struct{}{})
}

func (c *EAClient) postJSON(ctx context.Context, path string, body any) ([]byte, error) {
	bs, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(bs))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, respBody)
	}
	return respBody, nil
}

func (c *EAClient) PASSTHROUGH_getJSON(ctx context.Context, path string, body any) ([]byte, error) {
	bs, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.PASSTHROUGH_BaseURL+path, bytes.NewReader(bs))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, respBody)
	}
	return respBody, nil
}

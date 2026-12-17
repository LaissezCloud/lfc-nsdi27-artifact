package dynamo_configurator

import (
    "bytes"
    "encoding/json"
    "io"
    "log"
    "time"
    "strings"
    "context"
    "net/http"
    "sync"

    EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// ---------------------------------------------------------
// DynamoConfigurator: wraps the Dynamo configurator service
// ---------------------------------------------------------

type DynamoConfigurator struct {
	baseURL     string // e.g. "http://dynamo-app_1-daiconfig:9000"
	marginalURL string // baseURL + "/marginal_ttft"
	healthURL   string // baseURL + "/health"

	client  *http.Client
	mu      sync.RWMutex
	cluster map[string]int
}

// Create a new DUT with an initial cluster state.
func NewDynamoConfigurator(baseURL string, initialCluster map[string]int) *DynamoConfigurator {
	base := strings.TrimRight(baseURL, "/")
	marginal := base + "/marginal_ttft"
	health := base + "/health"

	cpy := make(map[string]int, len(initialCluster))
	for k, v := range initialCluster {
		cpy[k] = v
	}

	return &DynamoConfigurator{
		baseURL:     base,
		marginalURL: marginal,
		healthURL:   health,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		cluster: cpy,
	}
}


// ---------------------------------------------------------
// RUN / STOP  (stubs for now; you can add real logic later)
// ---------------------------------------------------------

func (d *DynamoConfigurator) Run(ctx context.Context) {
	d.waitForPlanner(ctx)
	log.Println("[DynamoDUT] configurator ready (Run currently busy loop)")
    for { }
}

func (d *DynamoConfigurator) Stop() {
    // TODO: stop workload, aggregation, timers, background threads, etc.
    log.Printf("[DynamoConfigurator] Stop() called — no-op for now.")
}

// ---------------------------------------------------------
// Core marginal throughput call to Python Dynamo service
// ---------------------------------------------------------

type marginalReq struct {
	Cluster map[string]int      `json:"cluster"`
	Node    marginalReqNode     `json:"node"`
	GS      string              `json:"gs"`
}

type marginalReqNode struct {
	NodeType string         `json:"NodeType"`
	Locality string         `json:"locality"`
	RelTo    string         `json:"RelTo"`
	Meta     map[string]any `json:"Meta"`
}

type marginalResp struct {
	BaseTput float64 `json:"base_ttft"`
	NewTput  float64 `json:"new_ttft"`
}

func (d *DynamoConfigurator) Profiled_marginal_util_ttft(n EA.NodeSpec, gs string) (float64, float64) {
	d.mu.RLock()
	clusterCopy := make(map[string]int, len(d.cluster))
	for k, v := range d.cluster {
		clusterCopy[k] = v
	}
	d.mu.RUnlock()

	reqBody := marginalReq{
		Cluster: clusterCopy,
		Node: marginalReqNode{
			NodeType: n.NodeType,
			Locality: n.Locality,
			RelTo:    n.RelTo,
			Meta:     n.Meta,
		},
		GS: gs,
	}

	buf, err := json.Marshal(reqBody)
	if err != nil {
		log.Printf("[DynamoDUT] marshal error: %v", err)
		return 0, 0
	}
	log.Printf("[DynamoDUT] sending to configurator: %s", string(buf))

	resp, err := d.client.Post(d.marginalURL, "application/json", bytes.NewReader(buf))
	if err != nil {
		log.Printf("[DynamoDUT] HTTP POST error: %v", err)
		return 0, 0
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		log.Printf("[DynamoDUT] non-200 from configurator: %d body=%s", resp.StatusCode, string(body))
		return 0, 0
	}

	var out marginalResp
	if err := json.Unmarshal(body, &out); err != nil {
		log.Printf("[DynamoDUT] decode response error: %v", err)
		return 0, 0
	}

	return out.BaseTput, out.NewTput
}

// -----------------------------------------------------
// Stubbed interface elements you will fill in later
// -----------------------------------------------------

func (d *DynamoConfigurator) Cold_start_time(n EA.NodeSpec) float64 {
    return 60.0 // TODO
}

func (d *DynamoConfigurator) Remaining_budget() float64 {
    return 1.0 // TODO
}

func (d *DynamoConfigurator) Remaining_work() float64 {
    return 1.0 // TODO
}

func (d *DynamoConfigurator) Time_till_next_checkpoint(n EA.NodeSpec) float64 {
    return 0.0 // TODO
}

func (d *DynamoConfigurator) Time_since_last_checkpoint(n EA.NodeSpec) float64 {
    return 0.0 // TODO
}

// -----------------------------------------------------
// Cluster tracking (EA calls these on fills)
// -----------------------------------------------------

func (d *DynamoConfigurator) AddNode(n EA.NodeSpec) {
    key := n.NodeType + "_" + n.Locality
    d.mu.Lock()
    d.cluster[key]++
    d.mu.Unlock()
}

func (d *DynamoConfigurator) RemoveNode(n EA.NodeSpec) {
    key := n.NodeType + "_" + n.Locality
    d.mu.Lock()
    if d.cluster[key] > 0 {
        d.cluster[key]--
    }
    d.mu.Unlock()
}


// -----------------------------------------------------
// Helper
// -----------------------------------------------------
func (d *DynamoConfigurator) waitForPlanner(ctx context.Context) {
	deadline := time.Now().Add(30 * time.Second)

	log.Printf("[DynamoDUT] waiting for configurator health at %s ...", d.healthURL)

	for {
		if time.Now().After(deadline) {
			log.Fatalf("[DynamoDUT] configurator did not become ready in time")
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.healthURL, nil)
		if err != nil {
			log.Printf("[DynamoDUT] health request build error: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		resp, err := d.client.Do(req)
		if err == nil && resp.StatusCode == http.StatusOK {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			log.Println("[DynamoDUT] configurator health OK")
			return
		}

		if resp != nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}

		log.Printf("[DynamoDUT] configurator not ready yet: %v", err)
		time.Sleep(1 * time.Second)
	}
}

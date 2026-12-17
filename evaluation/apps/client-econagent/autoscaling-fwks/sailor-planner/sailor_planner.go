package sailor_planner

import (
    "bytes"
    "encoding/json"
    "io"
    "log"
    "fmt"
    "time"
    "strings"
    "context"
    "net/http"
    "sync"

    EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// -----------------------------------------------------
// Sailor: wraps the Sailor planner service
// -----------------------------------------------------

type Sailor struct {
	baseURL     string // e.g. "http://sailor-app_1-splanner"
	baseURL_p   string // e.g. "http://sailor-app_1-splanner:9000"
	port        string // e.g. "9000"
	marginalURL string // baseURL_p + "/marginal_tput"
	healthURL   string // baseURL_p + "/health"
    
    globalBatchSize  int
    microBatchSize   int

	client  *http.Client
	mu      sync.RWMutex
	cluster map[string]int
}

// Create a new DUT with an initial cluster state.
func NewSailor(baseURL string, port string, initialCluster map[string]int) *Sailor {
	base := strings.TrimRight(baseURL, "/")
	marginal := base +":"+port+ "/marginal_tput"
	health := base +":"+port+ "/health"

	cpy := make(map[string]int, len(initialCluster))
	for k, v := range initialCluster {
		cpy[k] = v
	}

	return &Sailor{
		baseURL:     base,
		baseURL_p:   base+":"+port,
		marginalURL: marginal,
		healthURL:   health,
        globalBatchSize: 1024,
        microBatchSize: 1,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		cluster: cpy,
	}
}


// -----------------------------------------------------
// RUN / STOP  (stubs for now)
// -----------------------------------------------------

func (d *Sailor) Run(ctx context.Context) (float64, float64) {
    d.waitForPlanner(ctx)
    time.Sleep(15 * time.Second)
    log.Println("[SailorDUT] Planner ready, launching RUN")

    // Build JSON payload
    req := map[string]interface{}{
        "global_batch_size": d.globalBatchSize,
        "microbatch":        d.microBatchSize,
    }
    buf, err := json.Marshal(req)
    if err != nil {
        log.Printf("[SailorDUT] JSON marshal error: %v", err)
        return 0, 0
    }

    // POST /run
    resp, err := d.client.Post(
        d.baseURL+":8080/run",
        "application/json",
        bytes.NewReader(buf),
    )
    if err != nil {
        log.Printf("[SailorDUT] HTTP POST error: %v", err)
        return 0, 0
    }
    defer resp.Body.Close()

    // Parse response
    var runResp struct {
        JobID string                 `json:"job_id"`
        Plan  map[string]interface{} `json:"plan"`
        Err   string                 `json:"error"`
        Job   string                 `json:"job"` // in case using old format
    }

    if err := json.NewDecoder(resp.Body).Decode(&runResp); err != nil {
        log.Printf("[SailorDUT] JSON decode error: %v", err)
        return 0, 0
    }

    if runResp.Err != "" {
        log.Printf("[SailorDUT] Run error: %s", runResp.Err)
        return 0, 0
    }

    // If no job_id returned, fallback
    jobID := runResp.JobID
    if jobID == "" {
        jobID = "default"
    }

    log.Printf("[SailorDUT] Run accepted. JobID=%s", jobID)

    // =============================
    // WAIT FOR JOB COMPLETION
    // =============================
    for {
        select {
        case <-ctx.Done():
            log.Println("[SailorDUT] Context cancelled")
            return 0, 0

        default:
            // poll /status
            url := fmt.Sprintf("%s:8080/status?job_id=%s", d.baseURL, jobID)
            statusResp, err := d.client.Get(url)
            if err != nil {
                log.Printf("[SailorDUT] status poll error: %v", err)
                time.Sleep(1 * time.Second)
                continue
            }

            var st struct {
                JobID string `json:"job_id"`
                State string `json:"state"`
                Err   string `json:"error"`
            }

            if err := json.NewDecoder(statusResp.Body).Decode(&st); err != nil {
                statusResp.Body.Close()
                time.Sleep(1 * time.Second)
                continue
            }
            statusResp.Body.Close()

            if st.State == "completed" {
                log.Println("[SailorDUT] Training completed")
                return 1.0, 1.0
            }

            if st.State == "failed" {
                log.Println("[SailorDUT] Training FAILED")
                return 0, 0
            }

            time.Sleep(1 * time.Second)
        }
    }
}

func (d *Sailor) Stop() {
    // TODO: stop workload, aggregation, timers, background threads, etc.
    log.Printf("[Sailor] Stop() called — no-op for now.")
}

// -----------------------------------------------------
// Core marginal throughput call to Python Sailor service
// -----------------------------------------------------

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
	BaseTput float64 `json:"base_tput"`
	NewTput  float64 `json:"new_tput"`
}

func (d *Sailor) Profiled_marginal_util_tput(n EA.NodeSpec, gs string) (float64, float64) {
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
		log.Printf("[SailorDUT] marshal error: %v", err)
		return 0, 0
	}
	log.Printf("[SailorDUT] sending to planner: %s", string(buf))

	resp, err := d.client.Post(d.marginalURL, "application/json", bytes.NewReader(buf))
	if err != nil {
		log.Printf("[SailorDUT] HTTP POST error: %v", err)
		return 0, 0
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		log.Printf("[SailorDUT] non-200 from planner: %d body=%s", resp.StatusCode, string(body))
		return 0, 0
	}

	var out marginalResp
	if err := json.Unmarshal(body, &out); err != nil {
		log.Printf("[SailorDUT] decode response error: %v", err)
		return 0, 0
	}

	return out.BaseTput, out.NewTput
}

// -----------------------------------------------------
// Stubbed interface elements you will fill in later
// -----------------------------------------------------

func (d *Sailor) Cold_start_time(n EA.NodeSpec) float64 {
    return 6.0 // TODO
}

func (d *Sailor) Remaining_budget() float64 {
    return 1.0 // TODO
}

func (d *Sailor) Remaining_work() float64 {
    return 1.0 // TODO
}

func (d *Sailor) Price_per_tput() float64 {
    return 10000.0 // TODO
}

func (d *Sailor) Time_till_next_checkpoint(n EA.NodeSpec) float64 {
    return 0.0 // TODO
}

func (d *Sailor) Time_since_last_checkpoint(n EA.NodeSpec) float64 {
    return 0.0 // TODO
}

// -----------------------------------------------------
// Cluster tracking (EA calls these on fills)
// -----------------------------------------------------

func (d *Sailor) AddNode(n EA.NodeSpec) {
    key := n.NodeType + "_" + n.Locality
    d.mu.Lock()
    d.cluster[key]++
    d.mu.Unlock()
}

func (d *Sailor) RemoveNode(n EA.NodeSpec) {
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
func (d *Sailor) waitForPlanner(ctx context.Context) {
	deadline := time.Now().Add(30 * time.Second)

	log.Printf("[SailorDUT] waiting for planner health at %s ...", d.healthURL)

	for {
		if time.Now().After(deadline) {
			log.Fatalf("[SailorDUT] planner did not become ready in time")
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.healthURL, nil)
		if err != nil {
			log.Printf("[SailorDUT] health request build error: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		resp, err := d.client.Do(req)
		if err == nil && resp.StatusCode == http.StatusOK {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			log.Println("[SailorDUT] planner health OK")
			return
		}

		if resp != nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}

		log.Printf("[SailorDUT] planner not ready yet: %v", err)
		time.Sleep(1 * time.Second)
	}
}

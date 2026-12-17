package policyadapter

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	AF "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
)

// ShadowRecorder captures what the workload's own (imperative) autoscaler would
// have done, without letting it touch the market.
//
// The simulator keeps its built-in grow/shrink logic enabled, but its market
// client is pointed here instead of at the EA, so every /grow, /shrink and /coo
// it issues is recorded and acknowledged. The simulator still observes the real
// cluster (node events and spend come from the EA on :8080), so the recorded
// intents are what the imperative policy would do given exactly the state the
// LLM produced. Bid prices are not shadowed: those are computed by the EA when
// it processes a request, which never happens here.
type ShadowRecorder struct {
	Sim   AF.ExternalPolicySimulator
	Out   io.Writer
	mu    sync.Mutex
	seq   uint64
	srv   *httptest.Server
	state atomic.Value // shadowState, refreshed off the request path
	stop  chan struct{}
}

// shadowState is a copy of what the simulator last reported. The recorder must
// never read the simulator from a request handler: the simulator calls grow and
// shrink while holding its own lock, so PolicyView would deadlock against the
// very request being recorded.
type shadowState struct {
	Tick    int
	Phase   string
	Held    []string
	Metrics map[string]float64
}

type shadowIntent struct {
	Time     time.Time          `json:"ts"`
	Sequence uint64             `json:"seq"`
	Tick     int                `json:"tick"`
	Phase    string             `json:"phase"`
	Action   string             `json:"action"`
	Requests []json.RawMessage  `json:"requests,omitempty"`
	Held     []string           `json:"held"`
	Metrics  map[string]float64 `json:"metrics,omitempty"`
}

// StartShadowRecorder serves the EA's app-facing endpoints on a local address
// and returns it; point the simulator at Endpoint().
func StartShadowRecorder(sim AF.ExternalPolicySimulator, out io.Writer) *ShadowRecorder {
	r := &ShadowRecorder{Sim: sim, Out: out}
	mux := http.NewServeMux()
	for _, path := range []string{"/grow", "/shrink", "/coo"} {
		action := path[1:]
		mux.HandleFunc(path, func(w http.ResponseWriter, req *http.Request) {
			body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<20))
			r.record(action, body)
			w.WriteHeader(http.StatusAccepted)
		})
	}
	r.srv = httptest.NewServer(mux)
	r.stop = make(chan struct{})
	r.state.Store(shadowState{})
	go r.refresh()
	return r
}

func (r *ShadowRecorder) refresh() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-ticker.C:
		}
		view := r.Sim.PolicyView()
		held := make([]string, 0, len(view.Nodes))
		for _, n := range view.Nodes {
			held = append(held, n.ID)
		}
		r.state.Store(shadowState{Tick: view.Tick, Phase: view.Phase, Held: held, Metrics: view.Metrics})
	}
}

func (r *ShadowRecorder) Endpoint() string { return r.srv.URL }

func (r *ShadowRecorder) Close() {
	close(r.stop)
	r.srv.Close()
}

func (r *ShadowRecorder) record(action string, body []byte) {
	view, _ := r.state.Load().(shadowState)
	var requests []json.RawMessage
	if json.Valid(body) && len(body) > 0 {
		requests = append(requests, json.RawMessage(body))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	line, err := json.Marshal(shadowIntent{Time: time.Now().UTC(), Sequence: r.seq, Tick: view.Tick, Phase: view.Phase,
		Action: action, Requests: requests, Held: view.Held, Metrics: view.Metrics})
	if err != nil {
		return
	}
	if r.Out != nil {
		_, _ = r.Out.Write(append(line, '\n'))
	}
	log.Printf("[shadow-imperative] %s", line)
}

// shadowLogFile opens the shadow intent log next to the EA state file.
//
// The name must not start with the container name: run_agents.py's teardown
// removes every "<state dir>/<ns>_<app>*" file as a leftover state file, which
// would delete the log before the campaign can collect it.
func shadowLogFile(statePath, app string) (*os.File, error) {
	return os.OpenFile(filepath.Join(filepath.Dir(statePath), "shadow-intents-"+app+".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
}

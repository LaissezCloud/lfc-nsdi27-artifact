package policyadapter

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	AF "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
)

func TestShadowRecorderCapturesIntentsWithoutActing(t *testing.T) {
	sim := AF.EnableExternalPolicy(AF.NewLLMInferSimulator(1, false))
	var out bytes.Buffer
	rec := StartShadowRecorder(sim, &out)
	defer rec.Close()
	// The simulator holds its own lock while issuing market requests, so the
	// handler must answer without reading it.
	locked := make(chan struct{})
	go func() { sim.PolicyView(); close(locked) }()
	<-locked

	body := `[{"NodeType":"H100","locality":"Anywhere","relTo":""}]`
	resp, err := http.Post(rec.Endpoint()+"/grow", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("shadow must acknowledge the request: %s", resp.Status)
	}
	var got struct {
		Action   string            `json:"action"`
		Requests []json.RawMessage `json:"requests"`
		Held     []string          `json:"held"`
		Tick     int               `json:"tick"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &got); err != nil {
		t.Fatalf("intent log %q: %v", out.String(), err)
	}
	if got.Action != "grow" || len(got.Requests) != 1 || !strings.Contains(string(got.Requests[0]), "H100") {
		t.Fatalf("recorded intent: %+v", got)
	}
	// The recorder is the only endpoint the simulator talks to, so nothing can
	// have reached a market: the workload still holds nothing.
	if len(got.Held) != 0 || len(sim.PolicyView().Nodes) != 0 {
		t.Fatalf("shadow must not change holdings: %+v", got.Held)
	}
}

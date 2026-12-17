package fsms

import (
    "fmt"
    "time"
    "context"
    "bufio"
    "net/http"
    "encoding/json"
    "strings"
    "log"
    "sync"
    "math/rand"
    EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

type RandomState int

const (
	RandomStateIdle RandomState = iota
	RandomStateRunning
	RandomStateDone
	RandomStateFinished
)

type RandomSimulator struct {
    mu       sync.RWMutex
	Interval int
	Tick     int
	State    RandomState
    closeSim bool
    cluster  Cluster
    ea_is_up bool
    eaapi    *EAClient
}

func NewRandomSimulator(interval int) *RandomSimulator {
	return &RandomSimulator{
		Interval: interval,
		Tick:     0,          // every simulation loop, Tick += Interval
		State:    RandomStateIdle,  // initial state
        closeSim: false,
        cluster:  Cluster{nodes: make(map[string]NodeInfo)},
        eaapi:    NewEAClient("http://localhost:8080"),
	}
}

func (s *RandomSimulator) GetState() RandomState {
    s.mu.RLock()
    defer s.mu.RUnlock()
    return s.State
}

func (s *RandomSimulator) listenEvents(url string) error {
	req, _ := http.NewRequest("GET", url, nil)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
    fmt.Printf("[Check 4 event]\n")
	if err != nil {
		return err
	}
	defer func () {
        resp.Body.Close()
        s.ea_is_up = false
    } ()

	type ev struct {
		Instrument string `json:"instrument"`
		Type       string `json:"type"`
		Locality   string `json:"locality"`
		RelativeTo string `json:"relativeTo"`
	}

	sc := bufio.NewScanner(resp.Body)
	var buf strings.Builder

    fmt.Printf("[Scan event]\n")
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, ":") { // heartbeat
            s.ea_is_up = true
			continue
		}
		if strings.HasPrefix(line, "data:") {
			if buf.Len() > 0 {
				buf.WriteByte('\n')
			}
			buf.WriteString(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			continue
		}
		if line == "" && buf.Len() > 0 { // end of event
            fmt.Printf("[Got event] %s\n", buf.String())
			var e ev
			if json.Unmarshal([]byte(buf.String()), &e) == nil {
				switch e.Type {
				case "node.added":
                    // Remember that the locality only matches your request. You may get a node that is in fact more local, but you the user wouldn't know that.
                    var d NodeInfo
                    fmt.Printf("Adding Node %s with Locality: %s relative to %s\n", e.Instrument, e.Locality, e.RelativeTo)
                    switch e.Locality {
                    case "ScaleOut":
                        rd := s.cluster.nodes[e.RelativeTo]
                        d.ScaleOutID = rd.ScaleOutID
                        d.ScaleUpID  = s.cluster.nextScaleUp()
                        d.SocketID   = s.cluster.nextSocket()
                        d.NumaID     = s.cluster.nextNuma()
                    case "ScaleUp":
                        rd := s.cluster.nodes[e.RelativeTo]
                        d.ScaleOutID = rd.ScaleOutID
                        d.ScaleUpID  = rd.ScaleUpID
                        d.SocketID   = s.cluster.nextSocket()
                        d.NumaID     = s.cluster.nextNuma()
                    case "SameSocket":
                        rd := s.cluster.nodes[e.RelativeTo]
                        d.ScaleOutID = rd.ScaleOutID
                        d.ScaleUpID  = rd.ScaleUpID
                        d.SocketID   = rd.SocketID
                        d.NumaID     = s.cluster.nextNuma()
                    case "SameNUMA":
                        rd := s.cluster.nodes[e.RelativeTo]
                        d = rd
                    default:
                        d = NodeInfo{
                            ScaleOutID: s.cluster.nextScaleOut(),
                            ScaleUpID:  s.cluster.nextScaleUp(),
                            SocketID:   s.cluster.nextSocket(),
                            NumaID:     s.cluster.nextNuma(),
                        }
                    }
                    s.cluster.nodes[e.Instrument] = d
                    fmt.Printf("added: %s, scale_out: %d, scale_up: %d, socket: %d, numa: %d\n", e.Instrument, d.ScaleOutID, d.ScaleUpID, d.SocketID, d.NumaID)
				case "node.removed":
                    delete(s.cluster.nodes, e.Instrument)
                    fmt.Println("removed: ", e.Instrument)
				}
			}
		}
        buf.Reset()
	}
	return sc.Err()
}

func (s *RandomSimulator) Simulate(ctx context.Context) {
    s.ea_is_up = false
    go func() {
        url := "http://localhost:8080/events" 
        backoff := 100 * time.Millisecond
        for {
            if err := s.listenEvents(url); err != nil {
                log.Printf("listener error: %v", err)
            }
            time.Sleep(backoff)
            if backoff < 2*time.Second { backoff *= 2 }
        }
    }()
    for !s.ea_is_up { }
	for !s.closeSim {
		// Current State Work
		// Mostly autoscaling logic
		// May include metadata such as current state/workload/%of_epoch in the grow-shrink signal
        s.mu.Lock()
		switch s.State {
		case RandomStateIdle:
			// if so and so, then grow
            if resp, err := s.eaapi.Grow(ctx, "H100", "SameSocket", "H100_6"); err != nil {
                log.Fatalf("grow failed: %v", err)
            } else {
                log.Printf("grow response: %s", resp)
            }
		case RandomStateRunning:
            if(len(s.cluster.nodes) == 0) {
                s.Tick = 0
            }
			// if so and so, then shrink
		case RandomStateDone:
            if(len(s.cluster.nodes) != 0) {
                for k,_ := range s.cluster.nodes {
                    log.Printf("[random_fsm] shrinking node: %s", k)
                    
                    if resp, err := s.eaapi.Shrink(ctx, k); err != nil {
                        log.Fatalf("shrink failed: %v", err)
                    } else {
                        log.Printf("shrink response: %s", resp)
                    }
                }
            }
		case RandomStateFinished:
			// if so and so, then shrink
            if(len(s.cluster.nodes) == 0) {
                s.Stop()
            }
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

		// Next State Logic
		// These events can be parsed from an app trace file
		// or can be in response to app state changes for an actively running app
		// Should react to shrink & grow events from the listener
		nextState := s.State
		switch s.State {
		case RandomStateIdle:
			nextState = RandomStateRunning
		case RandomStateRunning:
            if(s.Tick >= 10) { 
                nextState = RandomStateDone
            }
		case RandomStateDone:
			nextState = RandomStateFinished
		case RandomStateFinished:
			nextState = RandomStateFinished
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

        if (s.Tick % 1000 == 0) { log.Printf("In state %d with tick at %d and cluster size at %d\n", s.State, s.Tick, len(s.cluster.nodes)) }

		s.State = nextState
        s.mu.Unlock()
        time.Sleep(1 * time.Second)
		s.Tick += s.Interval
	}
}

func (s *RandomSimulator) Stop() {
    s.closeSim = true
}

// Profiling Results
// These can be read in from a CSV but for random, they are random.
func (s *RandomSimulator) Profiled_marginal_util_availability(_ EA.NodeSpec, _ string) float64 {
    return rand.Float64()*3
}

func (s *RandomSimulator) Profiled_marginal_util_tput(_ EA.NodeSpec, _ string) float64 {
    return rand.Float64()*8
}


// Checkpointing Helpers

func (s *RandomSimulator) Time_till_next_checkpoint (_ EA.NodeSpec) float64 {
    // TODO: check when this node can be loaded with next checkpoint state
    return rand.Float64()*100;
}

func (s *RandomSimulator) Time_since_last_checkpoint (_ EA.NodeSpec) float64 {
    // TODO: check when last checkpoint was done ON THIS NODE
    return rand.Float64()*100;
}

// Redundancy Helpers

// If true, we have enough replicas that a scale-up/scale-down has no immediate effect on our end-to-end metrics
func (s *RandomSimulator) In_redundant_buffer_zone (_ EA.NodeSpec) bool {
    // TODO: check whether there exist other nodes of this categorization
    return rand.Intn(2) == 0;
}

// General Helpers

func (s *RandomSimulator) Cold_start_time (_ EA.NodeSpec) float64 {
    return rand.Float64();
}

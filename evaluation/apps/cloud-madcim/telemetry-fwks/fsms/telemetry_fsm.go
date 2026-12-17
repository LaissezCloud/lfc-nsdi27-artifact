package fsms

import (
	"fmt"
	MD "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim/madcim"
	CT "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim/telemetry-fwks/clustertrace"
	PD "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim/telemetry-fwks/powerdata"
	"log"
	"os"
	"strconv"
	"sync"
	"time"
)

type TelemetryState int

const (
	StateIdle TelemetryState = iota
	StateRunning
	StateDone
)

// In response to changing cluster resources, cluster policies may dictate throttling
// the available (effective) resource for a given node. 1.0 indicates no throttling
type Metrics struct {
	EffectivePower      float64
	EffectiveCompute    float64
	EffectiveCongestion float64
}

// MASTER/MADCIM-Aware Node Information
type MNodeInfo struct {
	Type string
	Geo  int
	Row  int
	Rack int
	Slot int
	Mtr  Metrics
}

type Cluster struct {
	mu    sync.RWMutex
	Nodes map[string]*MNodeInfo
}

type TelemetrySimulator struct {
	mu       sync.RWMutex
	Interval int
	Tick     int
	State    TelemetryState
	closeSim bool
	C        Cluster

	numPDUs     int
	runningCong map[string]float64
}

func NewTelemetrySimulator(interval int) *TelemetrySimulator {
	return &TelemetrySimulator{
		Interval:    interval,
		Tick:        0,         // every simulation loop, Tick += Interval
		State:       StateIdle, // initial state
		closeSim:    false,
		C:           Cluster{Nodes: make(map[string]*MNodeInfo)},
		runningCong: make(map[string]float64),
	}
}

func (s *TelemetrySimulator) GetState() TelemetryState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.State
}

var AlibabaMachineMap = map[string]string{
	"A10":  "A10",
	"V100": "GPU-series-1",
	"H100": "A800-SXM4-80GB",
	"A100": "A100-SXM4-80GB",
	"L40":  "GPU-series-2",
	"H200": "H800",
}

const (
	MADCIMPowerCacheDirEnv           = "MADCIM_POWER_CACHE_DIR"
	MADCIMPowerStartOffsetSecondsEnv = "MADCIM_POWER_START_OFFSET_SECONDS"
	MADCIMPowerPlaybackRateEnv       = "MADCIM_POWER_PLAYBACK_RATE"
	MADCIMPowerSampleStrideEnv       = "MADCIM_POWER_SAMPLE_STRIDE"
	MADCIMAlibabaTracePathEnv        = "MADCIM_ALIBABA_TRACE_PATH"
	MADCIMAlibabaTraceURLEnv         = "MADCIM_ALIBABA_TRACE_URL"
)

// Unlike the client-econagent fsms, these do not emit grow-shrink signals.
// They ready in telemetry or trace data and supply CalcPrice which is used only
// to reprice existing orders.
// Reminder that MD goes through all existing orders which were originally set up
// during market initialization and are maintained through reparte trades on buy/sell.

func (s *TelemetrySimulator) Simulate() {
	tbls, err := loadPowerTables()
	s.numPDUs = len(tbls)
	if err != nil {
		log.Fatal(err)
	}
	powerStartOffset, err := loadPowerStartOffset()
	if err != nil {
		log.Fatal(err)
	}
	powerPlaybackRate, err := loadPowerPlaybackRate()
	if err != nil {
		log.Fatal(err)
	}
	if powerStartOffset > 0 {
		log.Printf("cloud-madcim using power trace start offset %s", powerStartOffset)
	}
	if powerPlaybackRate != 1.0 {
		log.Printf("cloud-madcim using power trace playback rate %.3fx", powerPlaybackRate)
	}

	if row, ok := tbls[25].RowByTime(813300000000); ok {
		fmt.Printf("At time %d: measured=%.6f, production=%.6f\n",
			row.Time, row.Measured, row.Production)
	} else {
		fmt.Println("time 100020 not found")
	}
	alispottbl, err := loadAlibabaSpotTrace()
	if err != nil {
		log.Fatal(err)
	}

	if row, ok := alispottbl.RowByTime(215336); ok {
		fmt.Printf("At start time %d and finish time %d: nodetype=%s, jobtype=%s\n",
			row.StartTime, row.FinishTime, row.NodeType, row.JobType)
	} else {
		fmt.Println("time 215336 not found")
	}

	congesBtwn := alispottbl.CongestionBetween(time.Unix(0, 0), time.Unix(1, 0))
	for abk, congk := range AlibabaMachineMap {
		fmt.Printf("Congestion Between %s(%s) : %f\n", abk, congk, congesBtwn[congk])
	}

	// Read Telemetry and update per-node (oracle node name) metrics
	for s.State != StateDone || s.closeSim {
		// Current State Work
		// Mostly autoscaling logic
		// May include metadata such as current state/workload/%of_epoch in the grow-shrink signal
		s.mu.Lock()
		switch s.State {
		case StateIdle:
			// if so and so, then grow
		case StateRunning:
			// if so and so, then shrink
		case StateDone:
			// if so and so, then shrink
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

		// Next State Logic
		// These events can be parsed from an app trace file
		// or can be in response to app state changes for an actively running app
		nextState := s.State
		switch s.State {
		case StateIdle:
			nextState = StateRunning
		case StateRunning:
			nextState = StateRunning
		case StateDone:
			nextState = StateDone
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

		congesBtwn := alispottbl.CongestionBetween(time.Unix(int64(s.Tick), 0), time.Unix(int64(s.Tick+s.Interval), 0))
		powerTickSeconds := float64(s.Tick) * powerPlaybackRate
		d := time.Duration(powerTickSeconds*float64(time.Second)) + powerStartOffset

		for abk, congk := range AlibabaMachineMap {
			s.runningCong[abk] = s.runningCong[abk] + congesBtwn[congk]
			if s.runningCong[abk] < 0 {
				s.runningCong[abk] = 0
			}
		}

		s.C.mu.Lock()
		for _, mNodeInf := range s.C.Nodes {
			// Power Consumed by External Demand
			// 4 racks per row, PDUs are per-rack. wrap if go over
			r := tbls[(mNodeInf.Rack+mNodeInf.Row*4)%s.numPDUs].FirstAfter(powerTraceTime(d))
			mNodeInf.Mtr.EffectivePower = 1.0 - r.Measured
			// Faults
			mNodeInf.Mtr.EffectiveCompute = 1.0 // no faults
			// External Demand-Induced Congestion
			mNodeInf.Mtr.EffectiveCongestion = min(1.0-s.runningCong[mNodeInf.Type], 0.0)
		}
		s.C.mu.Unlock()
		s.State = nextState
		s.mu.Unlock()
		time.Sleep(1 * time.Second)
		s.Tick += s.Interval
	}
}

func loadPowerTables() ([]PD.Table, error) {
	cacheDir := os.Getenv(MADCIMPowerCacheDirEnv)
	if cacheDir != "" {
		tbls, err := PD.LoadPowerCSVsFromDir(cacheDir)
		if err == nil {
			log.Printf("cloud-madcim using cached Google power traces from %s", cacheDir)
			return tbls, nil
		}
		log.Printf("cloud-madcim failed to use cached Google power traces from %s: %v; falling back to remote URLs", cacheDir, err)
	}
	return PD.LoadPowerCSVs()
}

// powerTraceTime converts an offset into the replay to the Google PowerData
// 2019 trace's time unit. The CSV "time" column is in MICROSECONDS (Borg-trace
// convention; PD.Row.Time stores it as read).
func powerTraceTime(d time.Duration) uint64 {
	if d < 0 {
		return 0
	}
	return uint64(d.Microseconds())
}

func loadPowerStartOffset() (time.Duration, error) {
	raw := os.Getenv(MADCIMPowerStartOffsetSecondsEnv)
	if raw == "" {
		return 0, nil
	}
	seconds, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", MADCIMPowerStartOffsetSecondsEnv, raw, err)
	}
	if seconds < 0 {
		return 0, fmt.Errorf("invalid %s=%q: must be non-negative", MADCIMPowerStartOffsetSecondsEnv, raw)
	}
	return time.Duration(seconds) * time.Second, nil
}

func loadPowerPlaybackRate() (float64, error) {
	raw := os.Getenv(MADCIMPowerPlaybackRateEnv)
	envName := MADCIMPowerPlaybackRateEnv
	if raw == "" {
		raw = os.Getenv(MADCIMPowerSampleStrideEnv)
		envName = MADCIMPowerSampleStrideEnv
	}
	if raw == "" {
		return 1.0, nil
	}
	rate, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", envName, raw, err)
	}
	if rate <= 0 {
		return 0, fmt.Errorf("invalid %s=%q: must be positive", envName, raw)
	}
	return rate, nil
}

func loadAlibabaSpotTrace() (*CT.Table, error) {
	tracePath := os.Getenv(MADCIMAlibabaTracePathEnv)
	if tracePath != "" {
		tbl, err := CT.Load2026SpotGPUFromPath(tracePath)
		if err == nil {
			log.Printf("cloud-madcim using cached Alibaba spot GPU trace from %s", tracePath)
			return tbl, nil
		}
		log.Printf("cloud-madcim failed to use cached Alibaba spot GPU trace from %s: %v; falling back to remote URL", tracePath, err)
	}
	traceURL := os.Getenv(MADCIMAlibabaTraceURLEnv)
	if traceURL != "" {
		return CT.Load2026SpotGPUFromURL(traceURL)
	}
	return CT.Load2026SpotGPU()
}

func (s *TelemetrySimulator) Stop() {
	s.closeSim = true
}

func (s *TelemetrySimulator) Get_watts(n MD.NodeSpec) float64 {
	s.C.mu.RLock()
	defer s.C.mu.RUnlock()
	return s.C.Nodes[n.NodeType].Mtr.EffectivePower
}

func (s *TelemetrySimulator) Get_faults(n MD.NodeSpec) float64 {
	s.C.mu.RLock()
	defer s.C.mu.RUnlock()
	return s.C.Nodes[n.NodeType].Mtr.EffectiveCompute
}

func (s *TelemetrySimulator) Get_congestion(n MD.NodeSpec) float64 {
	s.C.mu.RLock()
	defer s.C.mu.RUnlock()
	return s.C.Nodes[n.NodeType].Mtr.EffectiveCongestion
}

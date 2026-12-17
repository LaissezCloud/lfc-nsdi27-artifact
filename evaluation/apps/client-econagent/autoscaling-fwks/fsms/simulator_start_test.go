package fsms

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWaitForWorkloadStartBlocksUntilSharedMarkerExists(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "start")
	t.Setenv(simulationStartBarrierEnv, marker)
	t.Setenv("OTEL_SERVICE_NAME", "train-app_1")

	done := make(chan bool, 1)
	go func() {
		done <- waitForWorkloadStart(context.Background(), 0)
	}()

	readyMarker := marker + ".ready.train-app_1"
	deadline := time.Now().Add(time.Second)
	for {
		if _, err := os.Stat(readyMarker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("workload did not publish its readiness marker")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-done:
		t.Fatal("workload started before the shared marker was released")
	default:
	}

	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatalf("release marker: %v", err)
	}
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("released workload start returned false")
		}
	case <-time.After(time.Second):
		t.Fatal("workload did not start after marker release")
	}
}

func TestWaitForWorkloadStartHonorsCancellation(t *testing.T) {
	t.Setenv(simulationStartBarrierEnv, filepath.Join(t.TempDir(), "missing"))
	t.Setenv("OTEL_SERVICE_NAME", "batch-app_1")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitForWorkloadStart(ctx, 0) {
		t.Fatal("canceled workload start returned true")
	}
}

package llmautoscaler

import (
	"context"
	"fmt"
	"time"
)

type SnapshotSource interface {
	Snapshot(context.Context) (Snapshot, error)
}

type PlanExecutor interface {
	ApplyMarketPlan(context.Context, MarketPlan) error
}

type DecisionClient interface {
	Decide(context.Context, Snapshot) (DecisionRecord, error)
}

type Recorder func(context.Context, string, any)

type ControllerConfig struct {
	ReconcileInterval time.Duration
	Cooldown          time.Duration
	DecisionTimeout   time.Duration
	RetryMin          time.Duration
	RetryMax          time.Duration
	Validation        ValidationConfig
	Events            <-chan struct{}
	Record            Recorder
}

type Controller struct {
	cfg       ControllerConfig
	source    SnapshotSource
	client    DecisionClient
	executor  PlanExecutor
	lastApply time.Time
}

func NewController(cfg ControllerConfig, source SnapshotSource, client DecisionClient, executor PlanExecutor) *Controller {
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = 10 * time.Second
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 10 * time.Second
	}
	if cfg.DecisionTimeout <= 0 {
		cfg.DecisionTimeout = 8 * time.Second
	}
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = time.Second
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 10 * time.Second
	}
	if cfg.Record == nil {
		cfg.Record = func(context.Context, string, any) {}
	}
	return &Controller{cfg: cfg, source: source, client: client, executor: executor}
}

func (c *Controller) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.cfg.ReconcileInterval)
	defer ticker.Stop()
	retry := c.cfg.RetryMin
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-c.cfg.Events:
		}
		if wait := c.cfg.Cooldown - time.Since(c.lastApply); !c.lastApply.IsZero() && wait > 0 {
			continue
		}
		err := c.cycle(ctx)
		if err == nil {
			retry = c.cfg.RetryMin
			continue
		}
		c.cfg.Record(ctx, "llm_plan_held", map[string]any{"error": err.Error(), "retry_after_ms": retry.Milliseconds()})
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retry):
		}
		retry *= 2
		if retry > c.cfg.RetryMax {
			retry = c.cfg.RetryMax
		}
	}
}

func (c *Controller) cycle(ctx context.Context) error {
	snapshot, err := c.source.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	decisionCtx, cancel := context.WithTimeout(ctx, c.cfg.DecisionTimeout)
	defer cancel()
	record, err := c.client.Decide(decisionCtx, snapshot)
	if err != nil {
		return fmt.Errorf("model decision: %w", err)
	}
	c.cfg.Record(ctx, "llm_plan_proposed", record)
	// Refresh safety- and budget-relevant state after inference. SnapshotSource
	// keeps the sequence stable across progress-only changes and increments it
	// for phase, resource, pending-action, market, or limit changes.
	live, err := c.source.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("refresh snapshot: %w", err)
	}
	if record.Plan.SnapshotSequence != live.Sequence {
		err := fmt.Errorf("stale plan after inference: live=%d plan=%d", live.Sequence, record.Plan.SnapshotSequence)
		c.cfg.Record(ctx, "llm_plan_rejected", map[string]any{"snapshot_hash": record.SnapshotHash, "decision_id": record.Plan.DecisionID, "error": err.Error()})
		return err
	}
	if err := ValidatePlan(live, record.Plan, c.cfg.Validation); err != nil {
		c.cfg.Record(ctx, "llm_plan_rejected", map[string]any{"snapshot_hash": record.SnapshotHash, "decision_id": record.Plan.DecisionID, "error": err.Error()})
		return fmt.Errorf("validate plan: %w", err)
	}
	if err := c.executor.ApplyMarketPlan(ctx, record.Plan); err != nil {
		return fmt.Errorf("apply plan: %w", err)
	}
	c.lastApply = time.Now()
	c.cfg.Record(ctx, "llm_plan_applied", map[string]any{"snapshot_hash": record.SnapshotHash, "decision_id": record.Plan.DecisionID})
	return nil
}

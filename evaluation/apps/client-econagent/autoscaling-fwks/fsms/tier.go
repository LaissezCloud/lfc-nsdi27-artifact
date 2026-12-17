package fsms

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
)

// Tier choice under a two-tier posted price (the fcfs-spot baseline: FCFS with
// on-demand at list, priority, may preempt spot; spot at 0.35 x list,
// preemptible). The market runs this only when it offers tiers (POST /tier
// answers "enabled"); in every other arm the first query fails or says
// disabled and the tenant never asks again, so nothing changes there.
//
// The choice is rule 1 (choosePlan), the same rule as everywhere: the
// cheapest option that still meets the deadline, allowing for a preemption as
// canPause does. Options are the two tiers for the configuration the tenant
// plans (rate = work per tick of that configuration):
//
//   - spot, if a node is free now (a spot request is served only by a free
//     node) and the tenant still finishes after losing it once and regaining
//     it (canPause: left >= work/rate + 2 cold): spot is the cheaper tier;
//   - otherwise on-demand, if it can have a node now (free, or held by a spot
//     tenant, which it preempts) and finishes (left >= work/rate + cold);
//   - if neither tier can have a node now the tenant waits in line: as spot if
//     it could still afford a preemption, else as on-demand (priority in line);
//   - if no option finishes, on-demand (the most work within the deadline).
//
// Afterwards a spot tenant becomes on-demand as soon as it could no longer
// afford a preemption (it "becomes urgent"); the market then moves its waiting
// requests ahead of spot requests and serves them from spot holders. A tenant
// never moves back to spot.

const (
	tierOnDemand = "ondemand"
	tierSpot     = "spot"
)

// tierQuote is the market's answer for one machine type.
type tierQuote struct {
	Enabled  bool    `json:"enabled"`
	Tier     string  `json:"tier"`
	OnDemand float64 `json:"ondemand_price"`
	Spot     float64 `json:"spot_price"`
	Free     int     `json:"free"`
	SpotHeld int     `json:"spot_held"`
}

// chooseTier is the rule above, a pure function of the quote and the plan.
func chooseTier(q tierQuote, work, left, cold, rate float64) string {
	slack := canPause(work, left, cold, rate)
	finishes := work <= 0 || (rate > 0 && left >= work/rate+cold)
	switch {
	case q.Free > 0 && slack:
		return tierSpot
	case q.Free+q.SpotHeld > 0:
		return tierOnDemand // finishes on-demand, or nothing finishes: most work
	case slack && finishes:
		return tierSpot // must wait either way; can afford to lose a node later
	default:
		return tierOnDemand
	}
}

// mustUpgrade: a spot tenant that could no longer afford a preemption.
func mustUpgrade(tier string, work, left, cold, rate float64) bool {
	return tier == tierSpot && !canPause(work, left, cold, rate)
}

// tierPolicy is one tenant's tier state.
type tierPolicy struct {
	mu    sync.Mutex
	state int // 0 not asked yet, 1 the market offers tiers, -1 it does not
	fails int // failed quotes; after 3 the market is taken to have no tiers
	tier  string
}

func tierAppID() string { return os.Getenv("OTEL_SERVICE_NAME") }

// postTier asks the market for a quote and, with tier set, records the choice.
func (c *EAClient) postTier(ctx context.Context, app, nodeType, tier string) (tierQuote, error) {
	var q tierQuote
	b, err := json.Marshal(map[string]string{"app": app, "type": nodeType, "tier": tier})
	if err != nil {
		return q, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.PASSTHROUGH_BaseURL+"/tier", bytes.NewReader(b))
	if err != nil {
		return q, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return q, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return q, nil // no tiers in this market
	}
	if resp.StatusCode/100 != 2 {
		return q, fmt.Errorf("POST /tier: %d %s", resp.StatusCode, body)
	}
	err = json.Unmarshal(body, &q)
	return q, err
}

// beforeGrow is called right before a tenant requests a node of nodeType: on
// its first request in a market with tiers it chooses its tier (chooseTier);
// later it only checks for the upgrade. tag names the tenant in the log.
func (p *tierPolicy) beforeGrow(ctx context.Context, api *EAClient, tag string, tick int, nodeType string, work, left, cold, rate float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state < 0 || api == nil {
		return
	}
	app := tierAppID()
	if p.state == 0 {
		q, err := api.postTier(ctx, app, nodeType, "")
		if err != nil {
			if p.fails++; p.fails >= 3 {
				p.state = -1
			}
			log.Printf("[tier] %s tick=%d quote failed: %v", tag, tick, err)
			return
		}
		if !q.Enabled {
			p.state = -1
			return
		}
		p.state = 1
		t := chooseTier(q, work, left, cold, rate)
		if _, err := api.postTier(ctx, app, nodeType, t); err != nil {
			log.Printf("[tier] %s tick=%d set %s failed: %v", tag, tick, t, err)
			p.state = 0
			return
		}
		p.tier = t
		log.Printf("[tier] %s tick=%d choose %s (type %s: free %d, spot-held %d; work %.1f left %.0f cold %.0f rate %.3f; slack for a preemption %v)",
			tag, tick, t, nodeType, q.Free, q.SpotHeld, work, left, cold, rate, canPause(work, left, cold, rate))
		return
	}
	p.upgradeLocked(ctx, api, tag, tick, nodeType, work, left, cold, rate)
}

// check is the periodic upgrade test for a tenant that has chosen spot.
func (p *tierPolicy) check(ctx context.Context, api *EAClient, tag string, tick int, nodeType string, work, left, cold, rate float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state != 1 || api == nil {
		return
	}
	p.upgradeLocked(ctx, api, tag, tick, nodeType, work, left, cold, rate)
}

func (p *tierPolicy) upgradeLocked(ctx context.Context, api *EAClient, tag string, tick int, nodeType string, work, left, cold, rate float64) {
	if !mustUpgrade(p.tier, work, left, cold, rate) {
		return
	}
	if _, err := api.postTier(ctx, tierAppID(), nodeType, tierOnDemand); err != nil {
		log.Printf("[tier] %s tick=%d upgrade failed: %v", tag, tick, err)
		return
	}
	p.tier = tierOnDemand
	log.Printf("[tier] %s tick=%d upgrade spot -> ondemand (work %.1f left %.0f cold %.0f rate %.3f: no slack for a preemption)",
		tag, tick, work, left, cold, rate)
}

// chosen reports the tier (empty before the choice or without tiers).
func (p *tierPolicy) chosen() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tier
}

package fcfs

import (
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
)

// Tenant-chosen tiers (the fcfs-spot baseline): first come first served with
// two tiers, as a cloud sells them today.
//
//   - on-demand: billed the list price; has priority over spot in every queue
//     and may preempt nodes held by spot tenants;
//   - spot: billed list x NonPreemptPriceFactor (0.35); preemptible.
//
// Each tenant chooses its own tier (and may change it while it runs) through
// SetTier; nobody else assigns tiers. A tenant that never chose is on-demand.
// Enabled by the line "tiers: tenant" in the preempt list; the static
// priority/victim patterns are then not used.

const (
	TierOnDemand = "ondemand"
	TierSpot     = "spot"
)

// tierOf is the tier the tenant chose; on-demand until it chooses.
func (s *Scheduler) tierOf(appID string) string {
	if t, ok := s.Tiers[appID]; ok {
		return t
	}
	return TierOnDemand
}

// TierQuote is what the market tells a tenant about the two tiers of one
// machine type: the price it would be billed in each, and how many nodes each
// tier could have now. A spot request is served now only by a free node; an
// on-demand request also by a node a spot tenant holds (it preempts it).
type TierQuote struct {
	Enabled  bool    `json:"enabled"`
	Tier     string  `json:"tier,omitempty"`
	Type     string  `json:"type,omitempty"`
	OnDemand float64 `json:"ondemand_price"`
	Spot     float64 `json:"spot_price"`
	Free     int     `json:"free"`
	SpotHeld int     `json:"spot_held"` // held by spot tenants other than the caller
}

// Quote answers a tier quote for appID on nodeType. Caller must hold Mu (read).
func (s *Scheduler) Quote(appID, nodeType string) TierQuote {
	q := TierQuote{Enabled: s.TierMode}
	if !s.TierMode {
		return q
	}
	q.Tier, q.Type = s.tierOf(appID), nodeType
	nodes := s.Cluster.ByType[nodeType]
	if len(nodes) > 0 {
		q.OnDemand = nodes[0].Price
		q.Spot = nodes[0].Price * s.NonPreemptPriceFactor
	}
	for _, n := range nodes {
		st := s.State[n.Name]
		switch {
		case st == nil || !st.Busy:
			q.Free++
		case st.Owner != appID && s.IsPreemptible(st.Owner):
			q.SpotHeld++
		}
	}
	return q
}

// SetTier records appID's tier and reorders every queue so that on-demand
// claims stand before spot claims (arrival order within a tier). It returns
// true when the tier changed. Caller must hold Mu.
func (s *Scheduler) SetTier(appID, tier string) bool {
	if !s.TierMode || (tier != TierOnDemand && tier != TierSpot) {
		return false
	}
	if s.tierOf(appID) == tier {
		if _, ok := s.Tiers[appID]; ok {
			return false
		}
	}
	s.Tiers[appID] = tier
	for _, m := range []map[string][]*shr.Claim{s.QName, s.QType, s.QTypeSO, s.QTypeSOSU, s.QTypeSOSUSock, s.QTypeSOSUSockNUMA} {
		for k, q := range m {
			m[k] = s.priorityFirst(q)
		}
	}
	return true
}

// priorityFirst is a stable partition: priority claims first, each class in
// its existing (arrival) order.
func (s *Scheduler) priorityFirst(q []*shr.Claim) []*shr.Claim {
	out := make([]*shr.Claim, 0, len(q))
	for _, c := range q {
		if s.IsPriority(c.AppID) {
			out = append(out, c)
		}
	}
	for _, c := range q {
		if !s.IsPriority(c.AppID) {
			out = append(out, c)
		}
	}
	return out
}

// PreemptFor serves a waiting claim of a tenant that has just become
// on-demand from nodes held by spot tenants, as a new on-demand claim would
// be served (NewClaim). Caller must hold Mu.
func (s *Scheduler) PreemptFor(c *shr.Claim) ([]Fill, []Preempted, error) {
	if c == nil || c.Remaining == 0 || !s.IsPriority(c.AppID) {
		return nil, nil, nil
	}
	nodes, err := s.clusterNodesForClaim(c)
	if err != nil {
		return nil, nil, err
	}
	for _, n := range nodes {
		if st := s.State[n.Name]; st == nil || !st.Busy {
			return nil, nil, nil // a free node would have served it: leave it to the queue
		}
	}
	return s.tryPreempt(c, nodes)
}

package fsms

import "math"

// Budget pacing for the inference tenant (INFER_APP_VALUE > 0).
//
// The tenant values serving at valueRef over its horizon (value per unit of
// work v = valueRef / T / arrival rate, as the spot and on-demand limits do)
// and bids v / (1 + mu) x useful rate. mu is the price of its budget: the
// adaptive pacing rule for budget-constrained bidding in repeated
// second-price auctions (Balseiro and Gur, Management Science 2019):
//
//	mu <- max(0, mu + eps x (spend this tick - remaining budget / remaining ticks))
//
// with the step eps = 1 / (valueRef / T x sqrt(T)). Spending faster than the
// budget allows raises mu and lowers the bid, so the tenant keeps only the
// cheaper ticks; spending slower lowers mu back towards bidding the full
// value. With a budget at or above what the service costs, mu stays 0 and
// the tenant bids its full value.

func (s *LLMInferSimulator) pacing() bool { return s.valueRef > 0 }

// paceMuMax bounds the shading: with INFER_APP_PACE_MIN_FRAC = f in (0,1) the
// bid never falls below f x the value (1/(1+mu) >= f); unset, mu <= 100.
func paceMuMax() float64 {
	f := bidEnvFloat("INFER_APP_PACE_MIN_FRAC", 0.0)
	if f <= 0 || f >= 1 {
		return 100.0
	}
	return 1.0/f - 1.0
}

func paceHoldEpisodes() bool { return bidEnvFloat("INFER_APP_PACE_HOLD", 0.0) > 0 }

// paceMuStart: mu at the start. With a minimum fraction set, the tenant starts
// at the shading its budget implies (valueRef / budget - 1), within
// [0, paceMuMax]; without it, at 0 (bid the full value).
func paceMuStart(valueRef, budget float64) float64 {
	if valueRef <= 0 || paceMuMax() >= 100.0 || budget <= 0 {
		return 0.0
	}
	return min(max(valueRef/budget-1.0, 0.0), paceMuMax())
}

// Pace_multiplier is mu (0 when pacing is off).
func (s *LLMInferSimulator) Pace_multiplier() float64 { return s.paceMu }

func (s *LLMInferSimulator) updatePace(paid float64) {
	if !s.pacing() {
		return
	}
	T := float64(max(s.maxTicks, 1))
	rho := max(s.budget, 0.0) / float64(max(s.maxTicks-s.Tick, 1))
	eps := 1.0 / (s.valueRef / T * math.Sqrt(T))
	if paceHoldEpisodes() && len(s.cluster.nodes) > 0 {
		// INFER_APP_PACE_HOLD=1: the price of the budget is revised between
		// holds, not within one: the deviation from the pace accrues while a
		// node is held and is applied when the tenant holds nothing again, so
		// the tenant does not sell a node it just paid the cold start for
		// because its own spending raised mu meanwhile.
		s.paceDebt += paid - rho
		return
	}
	s.paceMu = min(max(0.0, s.paceMu+eps*(s.paceDebt+paid-rho)), paceMuMax())
	s.paceDebt = 0
}

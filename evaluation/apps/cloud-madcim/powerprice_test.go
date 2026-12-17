package main

import (
	"math"
	"testing"
)

func TestPowerPremium(t *testing.T) {
	cases := []struct{ util, ref, scale, want float64 }{
		{0.70, 0.0, 65, 45.5},     // ref 0: scale x utilisation
		{0.60, 0.634, 14.7, 0.0},  // below the reference: no premium
		{0.634, 0.634, 14.7, 0.0}, // at the reference
		{0.697, 0.634, 14.7, 0.9261},
		{0.794, 0.634, 14.7, 2.352},
		{0.70, 0.634, 0, 0.0}, // scale 0 (nopower arm): no premium
	}
	for _, c := range cases {
		if got := powerPremium(c.util, c.ref, c.scale); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("powerPremium(%v, %v, %v) = %v, want %v", c.util, c.ref, c.scale, got, c.want)
		}
	}
}

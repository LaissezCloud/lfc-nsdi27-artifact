package fsms

import (
	"log"
	"os"
	"strconv"
	"strings"
)

// bidEnvFloat overrides a bid-affecting parameter from an env var when set.
// Unset or unparseable -> def, which preserves the caller's default including
// any per-instance randomness. Setting the var pins the value, making the
// parameter deterministic across instances for a controlled sweep.
func bidEnvFloat(name string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		log.Printf("[bidknobs] invalid %s=%q; using default %.3f", name, raw, def)
		return def
	}
	return v
}

// bidEnvInt is the integer analogue of bidEnvFloat (e.g. deadlines in ticks).
func bidEnvInt(name string, def int) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		log.Printf("[bidknobs] invalid %s=%q; using default %d", name, raw, def)
		return def
	}
	return v
}

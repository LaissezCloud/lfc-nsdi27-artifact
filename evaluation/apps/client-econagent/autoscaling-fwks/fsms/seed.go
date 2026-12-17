package fsms

import (
	"hash/fnv"
	"math/rand"
	"os"
	"strconv"
)

func deterministicSeed(tag string) int64 {
	if raw := os.Getenv("LFC_APP_SEED"); raw != "" {
		if seed, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return seed
		}
	}

	idxStr := os.Getenv("LFC_APP_IDX")
	idx, err := strconv.Atoi(idxStr)
	if err != nil {
		idx = 1
	}

	h := fnv.New64a()
	_, _ = h.Write([]byte(tag))
	return int64(h.Sum64()&0x7fffffff) + int64(idx)
}

func newDeterministicRand(tag string) *rand.Rand {
	return rand.New(rand.NewSource(deterministicSeed(tag)))
}

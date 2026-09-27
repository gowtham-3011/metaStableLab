package main

import (
	"math"
	"math/rand/v2"
	"sort"
	"strconv"

	"metastablelab/internal/config"
)

// keyGen draws request keys: a Zipf-distributed hot set that the cache can
// hold, plus a fraction of one-off "cold" keys that always miss.
//
// The hot set is what makes a cache flush dangerous. Warming it back up
// takes one DB query per hot key, and when the popularity skew is low
// (zipf_s < 1) the first few thousand refills buy relatively little hit
// rate, so the DB stays overloaded for a long time.
// (Rejected alternative: math/rand's Zipf, which only supports s > 1, i.e.
// strongly skewed workloads that re-warm almost instantly.)
type keyGen struct {
	cdf  []float64
	cold float64
}

func newKeyGen(k config.Keys) *keyGen {
	cdf := make([]float64, k.HotKeys)
	total := 0.0
	for i := range cdf {
		total += 1 / math.Pow(float64(i+1), k.ZipfS)
		cdf[i] = total
	}
	for i := range cdf {
		cdf[i] /= total
	}
	return &keyGen{cdf: cdf, cold: k.ColdFraction}
}

// next returns the key for request id and whether it is a cold key.
func (g *keyGen) next(rng *rand.Rand, id int64) (string, bool) {
	if rng.Float64() < g.cold {
		return "c" + strconv.FormatInt(id, 10), true
	}
	i := sort.SearchFloat64s(g.cdf, rng.Float64())
	if i >= len(g.cdf) {
		i = len(g.cdf) - 1
	}
	return "h" + strconv.Itoa(i), false
}

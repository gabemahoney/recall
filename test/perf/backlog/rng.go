package backlog

// rng is a SplitMix64 generator. It is written out here rather than
// taken from math/rand so the generated backlog depends only on this
// file: a Go release that changes a standard-library algorithm cannot
// change what a seed produces, and two runs with one seed agree byte
// for byte on any toolchain.
type rng struct{ state uint64 }

// golden is 2^64 divided by the golden ratio, SplitMix64's increment.
const golden = 0x9E3779B97F4A7C15

// newRNG returns the generator for one stream of one seed. Streams keep
// the plan and every conversation independent: changing one
// conversation's messages (or adding a conversation) never shifts the
// random draws of another.
func newRNG(seed, stream uint64) *rng {
	r := &rng{state: seed}
	r.state = r.next() ^ ((stream + 1) * golden)
	return r
}

// next returns the next 64 random bits.
func (r *rng) next() uint64 {
	r.state += golden
	z := r.state
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

// intn returns a value in [0, n). n must be positive. The modulo bias
// is negligible for the small n used here and, more importantly, fixed.
func (r *rng) intn(n int) int {
	return int(r.next() % uint64(n))
}

// between returns a value in [lo, hi). hi must be greater than lo.
func (r *rng) between(lo, hi int) int {
	return lo + r.intn(hi-lo)
}

// percent returns a value in [0, 100).
func (r *rng) percent() int { return r.intn(100) }

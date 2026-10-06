package acceptance

// The package's default test parallelism (b.514). Most acceptance tests
// call t.Parallel: each runs its own serve, CLI children and state
// directory, so they overlap safely and the package stays far from Go's
// 600s package timeout. The tests that stay serial say why in their own
// doc comment (t.Setenv, a latency or progress-window bound, a port or
// socket that must stay closed).
//
// Go's default -parallel is GOMAXPROCS, which follows the host's CPU
// count, not any CPU quota the test runs under. On a large host every
// parallel test would start at once, each spawning recall processes,
// and CLI runs slow down until their own deadlines kill them.
// capDefaultParallel lowers the default to acceptanceMaxParallel. An
// explicit -parallel flag is always kept.

import (
	"flag"
	"strconv"
)

// acceptanceMaxParallel is the most parallel tests (and parallel
// subtests) this package runs at once when -parallel is not given.
const acceptanceMaxParallel = 8

// parallelFlag is the testing package's name for -parallel.
const parallelFlag = "test.parallel"

// capDefaultParallel sets -parallel to acceptanceMaxParallel unless the
// flag was given or its default is already lower. It parses the flags
// itself, so TestMain must call it before m.Run.
func capDefaultParallel() {
	flag.Parse()
	explicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == parallelFlag {
			explicit = true
		}
	})
	f := flag.Lookup(parallelFlag)
	if explicit || f == nil {
		return
	}
	if n, err := strconv.Atoi(f.Value.String()); err == nil && n <= acceptanceMaxParallel {
		return
	}
	if err := f.Value.Set(strconv.Itoa(acceptanceMaxParallel)); err != nil {
		panic("acceptance: set -" + parallelFlag + ": " + err.Error())
	}
}

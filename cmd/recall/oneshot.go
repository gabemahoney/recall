package main

// The one-shot availability open shared by `recall query`, `recall
// annotate` and `recall status` (with the secrets-exposure check's status,
// which runs through buildStatus). Each opens its provider here, so the
// test seam below reaches every one-shot provider this process builds.

import (
	"io"
	"time"

	"github.com/gabemahoney/recall/internal/serve"
)

// oneshotProbeTimeout is a test seam, not an operator knob: no flag,
// environment variable or config key sets it, and no production code
// path assigns it. Zero, as in every production process, leaves the
// one-shot provider's probes on availability.DefaultProbeTimeout, so the
// call is exactly serve.OpenOneshotAvailability(stateDir, stderr,
// opts...). This package's TestMain sets it once, before any test runs,
// so a probe of a healthy dependency on a loaded host does not time out
// in an in-process query or status (b.aws). Re-executed children of the
// test binary run TestMain too and get the same value.
var oneshotProbeTimeout time.Duration

// openOneshotAvailability opens the one-shot availability provider for
// stateDir (serve.OpenOneshotAvailability) with opts, adding
// serve.WithOneshotProbeTimeout only while oneshotProbeTimeout is set.
func openOneshotAvailability(stateDir string, stderr io.Writer, opts ...serve.OneshotOption) (*serve.OneshotAvailability, error) {
	if oneshotProbeTimeout > 0 {
		opts = append(opts, serve.WithOneshotProbeTimeout(oneshotProbeTimeout))
	}
	return serve.OpenOneshotAvailability(stateDir, stderr, opts...)
}

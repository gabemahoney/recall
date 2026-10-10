package testkit

import "time"

// ProbeBackstopTimeout is the availability.Probes.Timeout, and the bound
// of the context the probes run under, for a test whose probes must
// answer: up, a bare down reason, or a read's records or error. Serve's
// own per-probe deadline (availability.DefaultProbeTimeout, 500ms), which
// a zero Timeout selects, is product behaviour for a live process; under
// full-suite load even a local fake, an in-process store read or an
// in-memory SQLite ping can miss it, and the probe then reports its
// timeout result, so the test would fail on host speed rather than on
// what it checks (b.vya). A minute is a backstop far beyond what such a
// probe needs: a hung probe still fails the test, only later. It is also
// the context bound of a health check a harness runs itself, outside
// availability.Probes, whose answer must not depend on host speed
// (releaseQueryAvailability's TEI check).
//
// A probe stops at the earlier of its Timeout and its context's
// deadline, so the context is bounded no sooner than this. Only a test of
// the deadline itself keeps serve's deadline or a short Timeout, and it
// asserts the timeout result. See docs/guides/test-writing-guide.md.
const ProbeBackstopTimeout = time.Minute

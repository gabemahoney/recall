package testkit

// requiredEnv (Epic E16 / t3.o7w.yr.qt.3y) lives in an UNTAGGED file so
// the release harness's env-var error text is pinnable by a plain
// (untagged) unit test — no `-tags release` build, no live dial. The
// helper is release-tier logic (only called from release_harness.go's
// StartReleaseServe) but its output shape is a caller-visible contract:
// the make target's usage doc AND the acceptance suite's diagnostic
// both quote the exact spelling, so a wording drift here should fail a
// unit test at CI time rather than a release-tier smoke test later.

import (
	"fmt"
	"os"
)

// requiredEnv reads an env var and returns a typed error when unset or
// empty. The release tier requires explicit endpoint selection, so a
// missing var is a wiring bug rather than a signal to dial a default.
func requiredEnv(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("release harness: env %s is required (set it via `make release-validate` or export it explicitly)", key)
	}
	return v, nil
}

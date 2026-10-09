//go:build release

package testkit

// productionSidecarsAllowed is true in the release tier only: its harness
// (StartReleaseServe) serves the real sidecars, which `make
// release-validate` points it at, by default on the production ports. So
// CheckSidecarEnv lets a production port through in a release-tagged build;
// an unset or empty endpoint is still refused. The untagged twin,
// sidecar_tier_untagged.go, keeps it false.
const productionSidecarsAllowed = true

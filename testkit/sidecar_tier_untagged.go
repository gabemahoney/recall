//go:build !release

package testkit

// productionSidecarsAllowed is false outside the release tier: a recall
// child a testkit launcher starts is refused when its sidecar endpoint is
// on a production sidecar port (CheckSidecarEnv). Its release-tier twin,
// sidecar_tier_release.go, is the only place it is true. A constant, so no
// test can switch the check off at run time.
const productionSidecarsAllowed = false

//go:build !release && !integration

package testkit

// productionSidecarsAllowed is false outside the release and integration
// tiers: a recall child a testkit launcher starts is refused when its
// sidecar endpoint is on a production sidecar port (CheckSidecarEnv). Its
// twins, sidecar_tier_release.go and sidecar_tier_integration.go, are the
// only places it is true. A constant, so no test can switch the check off
// at run time.
const productionSidecarsAllowed = false

//go:build integration && !release

package testkit

// productionSidecarsAllowed is true in the integration tier: its tests
// (`go test -tags integration`, such as internal/llm's live-llama test and
// test/acceptance's topic-recall test) target a live sidecar, by default
// on the production ports, and one that launches a recall child through a
// testkit launcher hands the child that endpoint. So CheckSidecarEnv lets a
// production port through in an integration-tagged build; an unset or
// empty endpoint is still refused, so such a test sets both endpoints
// explicitly. With the release tag set too, sidecar_tier_release.go
// applies instead (the same value); the untagged twin,
// sidecar_tier_untagged.go, keeps it false.
const productionSidecarsAllowed = true

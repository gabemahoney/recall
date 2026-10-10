// Package sidecarpin holds the one closed sidecar endpoint every
// test-launched recall child is pinned to (b.gbr, b.mzt, b.u7o):
// testkit.ClosedSidecarEndpoint is this constant, and its doc says why
// the value is safe.
//
// It is its own package, importing nothing, so test-support code that is
// built into a binary pins the same value without importing testkit (and
// with it package testing): the eval harness (test/eval/harness), whose
// executor and `recall` wrapper script pin both sidecar endpoints of the
// recall children the eval runs. Test code uses
// testkit.ClosedSidecarEndpoint and testkit.ClosedSidecarEnv.
package sidecarpin

// ClosedEndpoint is the sidecar URL a test pins RECALL_TEI_ENDPOINT and
// RECALL_LLM_ENDPOINT to: loopback port 1, where nothing listens, so a
// recall child's sidecar requests are refused at once and never reach a
// live sidecar (see testkit.ClosedSidecarEndpoint).
const ClosedEndpoint = "http://127.0.0.1:1"

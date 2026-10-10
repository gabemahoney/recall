package testkit

// Pins the SRD's MCP transport figures (SR-14.5) once, against
// internal/mcp's exported constants: the request limit, the exact refusal
// text a request over it gets, and the floor of the response-event
// headroom. This is the only test file that spells these figures; every
// other test derives its sizes from internal/mcp's exported constants
// (mcp.MaxRequestBytes, mcp.RequestTooLargeText,
// mcp.MaxResponseEventBytes).

import (
	"testing"

	"github.com/gabemahoney/recall/internal/mcp"
)

func TestMCPSizes_MatchSRD(t *testing.T) {
	const (
		srdRequestLimit       = 16777216 // 16 MiB
		srdRefusal            = "MCP request too large: the limit is 16777216 bytes"
		srdResponseEventFloor = 134217728 // 128 MiB
	)
	if mcp.MaxRequestBytes != srdRequestLimit {
		t.Errorf("mcp.MaxRequestBytes = %d, want %d", mcp.MaxRequestBytes, srdRequestLimit)
	}
	if mcp.RequestTooLargeText != srdRefusal {
		t.Errorf("mcp.RequestTooLargeText = %q, want %q", mcp.RequestTooLargeText, srdRefusal)
	}
	if mcp.MaxResponseEventBytes < srdResponseEventFloor {
		t.Errorf("mcp.MaxResponseEventBytes = %d, want at least %d", mcp.MaxResponseEventBytes, srdResponseEventFloor)
	}
}

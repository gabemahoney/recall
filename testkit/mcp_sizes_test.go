package testkit

// Pins the specified MCP transport figures once, against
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

func TestMCPSizes_TransportLimits(t *testing.T) {
	const (
		requestLimit       = 16777216 // 16 MiB
		refusal            = "MCP request too large: the limit is 16777216 bytes"
		responseEventFloor = 134217728 // 128 MiB
	)
	if mcp.MaxRequestBytes != requestLimit {
		t.Errorf("mcp.MaxRequestBytes = %d, want %d", mcp.MaxRequestBytes, requestLimit)
	}
	if mcp.RequestTooLargeText != refusal {
		t.Errorf("mcp.RequestTooLargeText = %q, want %q", mcp.RequestTooLargeText, refusal)
	}
	if mcp.MaxResponseEventBytes < responseEventFloor {
		t.Errorf("mcp.MaxResponseEventBytes = %d, want at least %d", mcp.MaxResponseEventBytes, responseEventFloor)
	}
}

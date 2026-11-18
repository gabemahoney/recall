package testkit

// Raw MCP HTTP calls share the SDK's initialized session and caller declaration,
// but leave tool results undecoded so wire assertions retain every JSON number.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"

	"github.com/gabemahoney/recall/internal/mcp"
)

// RawMCPFramePOST sends frame verbatim and returns its HTTP status and body,
// including non-2xx responses. A nil session sends no session/caller headers,
// for pre-dispatch malformed-frame tests. Otherwise it borrows the initialized
// session's negotiated revision, ID and current caller without closing it.
// Reads have the shared call deadline and response headroom; returned bytes
// remain unredacted for exposure scans, while errors redact the caller.
func RawMCPFramePOST(ctx context.Context, endpoint string, frame []byte, session *MCPCallerSession) (status int, body []byte, err error) {
	caller := SurfaceCaller{}
	client := &http.Client{
		// A raw frame is sent once, and caller headers must not follow redirects.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if session != nil {
		caller = session.Caller()
		client.Transport = &callerRoundTripper{base: session.rt.base, caller: caller}
	}
	defer func() { err = caller.redactErr(err) }()
	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, endpoint, bytes.NewReader(frame))
	if err != nil {
		return 0, nil, fmt.Errorf("MCP raw frame: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if session != nil {
		req.Header.Set("Mcp-Session-Id", session.ID())
		req.Header.Set("Mcp-Protocol-Version", session.InitializeResult().ProtocolVersion)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("MCP raw frame: POST: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("MCP raw frame: close response: %w", closeErr))
		}
	}()
	body, err = io.ReadAll(io.LimitReader(resp.Body, mcp.MaxResponseEventBytes+1))
	if err != nil {
		return resp.StatusCode, body, fmt.Errorf("MCP raw frame: read response: %w", err)
	}
	if len(body) > mcp.MaxResponseEventBytes {
		return resp.StatusCode, nil, fmt.Errorf("MCP raw frame: response exceeds %d bytes", mcp.MaxResponseEventBytes)
	}
	return resp.StatusCode, body, nil
}

var rawMCPCallID atomic.Uint64

// CallMCPToolRaw makes exactly one tools/call on a borrowed initialized session.
// It returns the complete matching result object unchanged, including tool
// refusals. Transport and JSON-RPC failures remain errors. The caller owns the
// session; there is no initialization, retry or SDK CallToolResult conversion.
func CallMCPToolRaw(ctx context.Context, endpoint string, session *MCPCallerSession, name string, args map[string]any) (result json.RawMessage, err error) {
	if session == nil || session.ClientSession == nil {
		return nil, fmt.Errorf("MCP raw tools/call: initialized session required")
	}
	caller := session.Caller()
	defer func() { err = caller.redactErr(err) }()
	// String IDs cannot collide with the SDK session's numeric request IDs.
	id := fmt.Sprintf("testkit-raw-%d", rawMCPCallID.Add(1))
	frame, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": id, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": args},
	})
	if err != nil {
		return nil, fmt.Errorf("MCP raw tools/call: encode request: %w", err)
	}
	status, body, err := RawMCPFramePOST(ctx, endpoint, frame, session)
	if err != nil {
		return nil, err
	}
	result, err = rawMCPResult(body, id)
	if status != http.StatusOK {
		return nil, errors.Join(fmt.Errorf("MCP raw tools/call: HTTP status %d", status), err)
	}
	return result, err
}

// rawMCPResult extracts a matching response from JSON or completed SSE events.
// Only envelope fields are decoded; result and JSON-RPC error data stay raw.
func rawMCPResult(body []byte, id string) (json.RawMessage, error) {
	frames := [][]byte{body}
	if !bytes.HasPrefix(bytes.TrimSpace(body), []byte("{")) {
		frames = nil
		events := bytes.Split(bytes.ReplaceAll(body, []byte("\r\n"), []byte("\n")), []byte("\n\n"))
		// The last segment has no terminating blank line, so isn't an event.
		for _, event := range events[:len(events)-1] {
			var data [][]byte
			for _, line := range bytes.Split(event, []byte("\n")) {
				if rest, ok := bytes.CutPrefix(line, []byte("data:")); ok {
					data = append(data, bytes.TrimPrefix(rest, []byte(" ")))
				}
			}
			if len(data) != 0 {
				frames = append(frames, bytes.Join(data, []byte("\n")))
			}
		}
	}
	for _, frame := range frames {
		var wire struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  json.RawMessage `json:"result"`
			Error   *jsonrpc.Error  `json:"error"`
		}
		if err := json.Unmarshal(frame, &wire); err != nil {
			return nil, fmt.Errorf("MCP raw tools/call: invalid JSON-RPC response")
		}
		var gotID string
		if json.Unmarshal(wire.ID, &gotID) != nil || gotID != id {
			continue
		}
		if wire.JSONRPC != "2.0" {
			return nil, fmt.Errorf("MCP raw tools/call: invalid JSON-RPC version")
		}
		if wire.Error != nil {
			return nil, fmt.Errorf("MCP raw tools/call: %w", wire.Error)
		}
		if !bytes.HasPrefix(bytes.TrimSpace(wire.Result), []byte("{")) {
			return nil, fmt.Errorf("MCP raw tools/call: result is not an object")
		}
		return wire.Result, nil
	}
	return nil, fmt.Errorf("MCP raw tools/call: no matching response")
}

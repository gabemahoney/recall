package testkit

// Fetch surface adapters preserve the encoder's final newline and integer IDs.
// Process, environment, caller and transport ownership stays with the shared runners.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/gabemahoney/recall/internal/core"
)

// FetchRequest preserves absent IDs versus a supplied empty list on MCP.
type FetchRequest struct {
	IDs    *[]int64
	Cursor string
	Caller SurfaceCaller
}

// MCPArgs preserves int64 values without a float64 conversion.
func (r FetchRequest) MCPArgs() map[string]any {
	a := map[string]any{}
	if r.IDs != nil {
		a["ids"] = *r.IDs
	}
	if r.Cursor != "" {
		a["cursor"] = r.Cursor
	}
	return a
}

// FetchResult keeps raw stdout/text and the error conventions of each surface.
// Do not print Output or ErrText in diagnostics containing generated secrets.
type FetchResult struct {
	Surface  string
	Output   []byte
	ErrText  string
	ExitCode int
	IsError  bool
	Page     *core.FetchResponse
}

func (r FetchResult) String() string {
	return fmt.Sprintf("fetch(%s, %d output bytes, exit %d, isError %t)", r.Surface, len(r.Output), r.ExitCode, r.IsError)
}

func (r FetchResult) GoString() string { return r.String() }

func (r FetchResult) Rejected() bool { return r.ExitCode != 0 || r.IsError }
func (r FetchResult) NextCursor() string {
	if r.Page != nil && r.Page.NextCursor != nil {
		return *r.Page.NextCursor
	}
	return ""
}

func decodeFetchResult(r FetchResult) (FetchResult, error) {
	if r.Rejected() {
		return r, nil
	}
	r.Page = &core.FetchResponse{}
	if err := json.Unmarshal(r.Output, r.Page); err != nil {
		return r, fmt.Errorf("decode %s fetch response (%d bytes): %w", r.Surface, len(r.Output), err)
	}
	return r, nil
}

func RunCLIFetch(ctx context.Context, h *ServeHarness, req FetchRequest) (FetchResult, error) {
	args := []string{"fetch", "--json"}
	if req.Cursor != "" {
		args = append(args, "--cursor", req.Cursor)
	}
	if req.IDs != nil && len(*req.IDs) > 0 {
		args = append(args, "--")
		for _, id := range *req.IDs {
			args = append(args, strconv.FormatInt(id, 10))
		}
	}
	o, err := RunCLICommandOutcome(ctx, h, req.Caller, args...)
	if err != nil {
		return FetchResult{}, err
	}
	return decodeFetchResult(FetchResult{Surface: StatusSurfaceCLI, Output: []byte(o.Stdout), ErrText: o.Stderr, ExitCode: o.ExitCode})
}

// FetchResultFromMCP compares actual wire structuredContent with text, retaining
// exact numbers. raw is the complete tools/call result, not its RPC envelope or
// a re-marshaled SDK result. Errors omit response data from diagnostic text.
func FetchResultFromMCP(raw json.RawMessage) (FetchResult, error) {
	var res *struct {
		Content []struct {
			Type string  `json:"type"`
			Text *string `json:"text"`
		} `json:"content"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		IsError           bool            `json:"isError"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return FetchResult{}, fmt.Errorf("invalid MCP fetch result JSON")
	}
	if res == nil {
		return FetchResult{}, fmt.Errorf("nil MCP fetch result")
	}
	r := FetchResult{Surface: StatusSurfaceMCP, IsError: res.IsError}
	if len(res.Content) != 1 {
		return r, fmt.Errorf("MCP fetch content count = %d, want 1", len(res.Content))
	}
	tc := res.Content[0]
	if tc.Type != "text" || tc.Text == nil {
		return r, fmt.Errorf("MCP fetch content must carry text")
	}
	if res.IsError {
		r.ErrText = *tc.Text
		if len(res.StructuredContent) != 0 {
			return r, fmt.Errorf("MCP fetch error carries structured content")
		}
		return r, nil
	}
	r.Output = []byte(*tc.Text)
	var textValue, structuredValue any
	for _, part := range []struct {
		name string
		raw  []byte
		out  *any
	}{{"text", r.Output, &textValue}, {"structured content", res.StructuredContent, &structuredValue}} {
		// Valid also rejects trailing JSON values; Decode alone would not.
		if !json.Valid(part.raw) {
			return r, fmt.Errorf("MCP fetch %s is not JSON", part.name)
		}
		dec := json.NewDecoder(bytes.NewReader(part.raw))
		dec.UseNumber()
		if err := dec.Decode(part.out); err != nil {
			return r, fmt.Errorf("decode MCP fetch %s", part.name)
		}
	}
	if !reflect.DeepEqual(textValue, structuredValue) {
		return r, fmt.Errorf("MCP fetch structured content differs from text")
	}
	return decodeFetchResult(r)
}

func RunMCPFetch(ctx context.Context, h *ServeHarness, req FetchRequest) (result FetchResult, err error) {
	if h == nil {
		return FetchResult{}, fmt.Errorf("testkit.RunMCPFetch: nil harness")
	}
	session, err := DialMCPHTTPCaller(ctx, h.MCPURL, req.Caller)
	if err != nil {
		return FetchResult{}, err
	}
	defer func() {
		err = req.Caller.redactErr(errors.Join(err, session.Close()))
	}()
	res, err := CallMCPToolRaw(ctx, h.MCPURL, session, "recall_fetch", req.MCPArgs())
	if err != nil {
		return FetchResult{}, err
	}
	return FetchResultFromMCP(res)
}

func RunFetch(ctx context.Context, h *ServeHarness, req FetchRequest) (map[string]FetchResult, error) {
	cli, err := RunCLIFetch(ctx, h, req)
	if err != nil {
		return nil, err
	}
	mcp, err := RunMCPFetch(ctx, h, req)
	if err != nil {
		return nil, err
	}
	return map[string]FetchResult{StatusSurfaceCLI: cli, StatusSurfaceMCP: mcp}, nil
}

// CheckFetchEquivalence compares success bytes including the final newline;
// rejection comparison removes only surface spelling and presentation prefixes.
func CheckFetchEquivalence(rs map[string]FetchResult) error {
	c, cok := rs[StatusSurfaceCLI]
	m, mok := rs[StatusSurfaceMCP]
	if !cok || !mok {
		return fmt.Errorf("fetch parity requires CLI and MCP results")
	}
	if c.Rejected() != m.Rejected() {
		return fmt.Errorf("fetch surfaces disagree on rejection")
	}
	if c.Rejected() {
		ct := strings.TrimSuffix(withoutDisabledModeWarning(c.ErrText), "\n")
		ct = strings.TrimPrefix(ct, "recall: ")
		ct = strings.NewReplacer("<item-id>", "ids", "--cursor", "cursor").Replace(ct)
		mt := strings.TrimPrefix(m.ErrText, "recall_fetch: ")
		if len(c.Output) != 0 || ct != mt {
			return fmt.Errorf("fetch rejection outputs differ")
		}
		return nil
	}
	if withoutDisabledModeWarning(c.ErrText) != "" || m.ErrText != "" {
		return fmt.Errorf("fetch success has unexpected diagnostics")
	}
	if !bytes.HasSuffix(c.Output, []byte("\n")) || !bytes.Equal(c.Output, m.Output) {
		return fmt.Errorf("fetch JSON/text bytes differ or lack final newline (CLI %d, MCP %d bytes)", len(c.Output), len(m.Output))
	}
	return nil
}

package main

// Fetch's actual serve wiring over a real Runtime store and deployment. These
// tests cover current callers and continuation, the absence of availability
// probes, and a closed-store failure through the in-process MCP surface.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strconv"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

func TestServeFetchClosure_CurrentCallerAndContinuation(t *testing.T) {
	isolate(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	// One long message suffices to produce a real continuation. Detailed
	// packing boundaries and Unicode joins are the core tests' responsibility.
	body := strings.Repeat("界", 21_000)
	h := testkit.LoadQuerySizeCorpus(t, [][]string{{body}})
	testkit.VisibilityEmpty().Write(t, h.StateDir)
	dep, err := core.ResolveDeploymentStateDir(t.Context(), h.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	dep = dep.LoadAdminSecret(h.StateDir)
	dep.Clock = h.JSONL.Clock
	var id int64
	for _, item := range h.JSONL.Items(t) {
		id = item.ID
	}
	if id == 0 {
		t.Fatal("fixture has no message")
	}
	provider := &panicSwitchProvider{}
	provider.armed.Store(true)
	probes := 0
	rt := &serve.Runtime{
		Store: h.Store, Deployment: dep, Availability: provider,
		TopicDatabaseProbe: func(context.Context) bool { probes++; return false },
		TopicEmbedderProbe: func(context.Context) bool { probes++; return false },
	}
	deps := buildMCPDeps(rt, provider, io.Discard, true, nil)
	admin := core.DeclareCaller(w.AdminSecret.Reveal())
	ids := []int64{id}
	first, err := deps.Fetch(t.Context(), core.FetchRequest{IDs: &ids, Caller: admin})
	if err != nil || first == nil || !first.HasMore || first.NextCursor == nil || len(first.Messages) != 1 || first.Messages[0].ItemID != id || first.Messages[0].TextOffset == nil || *first.Messages[0].TextOffset != 0 {
		t.Fatalf("fresh fetch did not read the Runtime store and create a Piece: response %+v, error %v", first, err)
	}
	for _, caller := range []core.CallerDeclaration{{}, core.DeclareCaller(testkit.RosterUnknownPoster.Poster)} {
		got, err := deps.Fetch(t.Context(), core.FetchRequest{Cursor: *first.NextCursor, Caller: caller})
		if got != nil || !errors.Is(err, core.ErrAccessRefused) {
			t.Fatalf("continuation reused prior caller: response %+v, error %v", got, err)
		}
	}
	last, err := deps.Fetch(t.Context(), core.FetchRequest{Cursor: *first.NextCursor, Caller: admin})
	if err != nil || last == nil || last.HasMore || last.NextCursor != nil || len(last.Messages) != 1 || first.Messages[0].Text+last.Messages[0].Text != body {
		t.Fatalf("admin continuation did not finish the stored body: response %+v, error %v", last, err)
	}
	if probes != 0 {
		t.Fatalf("fetch consulted %d Topic probes", probes)
	}
	if rows, err := testkit.ReadQueryLog(t.Context(), h.Store); err != nil || len(rows) != 0 {
		t.Fatalf("fetch query log: %d rows, error %v", len(rows), err)
	}
}

func TestServeFetchClosure_ClosedStoreMCPFailure(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	dep, err := core.ResolveDeploymentStateDir(t.Context(), h.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if dep.Kind != core.DeploymentOpen {
		t.Fatalf("premise: deployment %q, want open", dep.Kind)
	}
	item := h.Item(testkit.ItemStandupSingleAlpha)
	id := item.ID
	var diagnostics bytes.Buffer
	rejections := 0
	rt := &serve.Runtime{Store: h.Store, Deployment: dep}
	deps := buildMCPDeps(rt, nil, &diagnostics, true, func(class core.RejectionClass, tool string, raw json.RawMessage, text string) {
		rejections++
		core.RecordRejection(t.Context(), rt.Store, &diagnostics, core.InvocationLogInputs{
			Surface: core.SurfaceMCP, RejectionClass: class, ToolName: tool,
			RawInput: string(raw), ErrorText: text, Cap: 100,
		})
	})
	ctx, cancel := context.WithTimeout(t.Context(), testkit.SurfaceCallTimeout)
	defer cancel()
	session, closeSession, err := mcp.NewInProcess(ctx, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer closeSession()
	call := func() *sdk.CallToolResult {
		t.Helper()
		callCtx, cancel := context.WithTimeout(t.Context(), testkit.SurfaceCallTimeout)
		defer cancel()
		res, err := session.CallTool(callCtx, &sdk.CallToolParams{Name: "recall_fetch", Arguments: map[string]any{"ids": []int64{id}}})
		if err != nil {
			t.Fatalf("MCP Go error: %v", err)
		}
		return res
	}
	// A positive control through these same built Deps proves the ID exists
	// and the session can reach its store before it is closed.
	if res := call(); res.IsError {
		t.Fatalf("readable-store control: %s", toolText(res))
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	res := call()
	if !res.IsError || len(res.Content) != 1 || res.StructuredContent != nil || len(res.InputRequests) != 0 {
		t.Fatal("closed-store failure must be one error content with no structured result or input requests")
	}
	content, ok := res.Content[0].(*sdk.TextContent)
	if !ok {
		t.Fatal("closed-store failure content must be text")
	}
	if !strings.HasPrefix(content.Text, "recall_fetch: core.Fetch:") || !strings.Contains(content.Text, "database is closed") {
		t.Error("closed-store failure must identify the fetch operation and closed database cause")
	}
	submittedIDs, _ := json.Marshal([]int64{id})
	for _, private := range []string{string(submittedIDs), `"ids"`, "item_id", item.Text, item.SourceRef, item.Scope, item.Author, item.ExternalID} {
		if private != "" && strings.Contains(content.Text, private) {
			t.Error("closed-store failure exposed submitted IDs or message-derived context")
		}
	}
	idText := strconv.FormatInt(id, 10)
	// Longer numbers cannot be this ID; mask them before scanning complete
	// decimal tokens so chance digit substrings do not count as leaks.
	longerNumbers := regexp.MustCompile(`[0-9]{` + strconv.Itoa(len(idText)+1) + `,}`)
	scanned := longerNumbers.ReplaceAllString(content.Text, "#")
	if regexp.MustCompile(`(^|[^0-9])` + idText + `([^0-9]|$)`).MatchString(scanned) {
		t.Error("closed-store failure exposed the requested ID as a decimal token")
	}
	if rejections != 0 || diagnostics.Len() != 0 {
		t.Fatalf("store failure recorded %d rejections, diagnostics %q", rejections, diagnostics.String())
	}
	// Reopen for durable evidence: zero recorder calls alone would not prove
	// that core did not write a log row of its own.
	if rows, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir); err != nil || len(rows) != 0 {
		t.Fatalf("invocation log: %d rows, error %v", len(rows), err)
	}
	if rows, err := testkit.ReadQueryLogStateDir(t.Context(), h.StateDir); err != nil || len(rows) != 0 {
		t.Fatalf("query log: %d rows, error %v", len(rows), err)
	}
}

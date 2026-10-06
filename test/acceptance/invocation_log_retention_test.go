package acceptance

// Retention acceptance over the real wire (SR-8.4/SR-6.2, epic t1.d9w.72).
// Proves the invocation_log cap is enforced end-to-end by a resident
// `recall serve` subprocess whose cap is set ONLY through the
// config.InvocationLogCapEnvVar environment variable — never a code-constant
// edit — and that when more rejection rows are produced than the cap allows,
// the table holds EXACTLY the cap and keeps the NEWEST rows (oldest-first
// eviction, SR-6.2).
//
// # Why unknown-tool calls, and why a LOGGING-ON harness
//
// mcp_dispatch is the only rejection class this epic can mint over the wire:
// a tools/call for a name absent from the canonical registered set records one
// mcp_dispatch row (internal/mcp/middleware.go). The recorder rides the SR-7
// query-log gate, so the row-writing middleware is only installed when logging
// is on (config.QueryLogEnvVar=config.QueryLogOn); a retention assertion
// against a logging-off server would be vacuous. Each unknown-tool call carries
// a DISTINGUISHABLE attempted name, so the surviving rows can be matched by
// name to the exact last-issued calls — not merely counted.
//
// The cap and the issue count are derived from ONE declared constant
// (retentionCap): the test issues retentionCap + retentionOverflow calls, then
// asserts count == retentionCap and that the survivors are the final
// retentionCap names in issue order, newest by id.

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// retentionCap is the SR-6.2 cap imposed on the subprocess via
// config.InvocationLogCapEnvVar. Small so the test issues a handful of calls;
// the single source of truth for both the env-var value and the expected
// surviving row count. Not a corpus literal — it is a retention bound — so the
// SR-10.1 no-literals lint does not apply.
const retentionCap = 3

// retentionOverflow is how many calls beyond the cap are issued, so the table
// is driven strictly past retentionCap and eviction is forced. Named alongside
// retentionCap so the total issue count reads as retentionCap+retentionOverflow
// with one edit site.
const retentionOverflow = 4

// retentionToolNamePrefix labels the fabricated unknown tool names issued by
// the retention test. Each call appends its zero-based index, so every
// attempted name is distinct and the survivor set can be matched to the exact
// last-issued calls. It is deliberately NOT a member of the canonical tool set,
// so every call is a bona fide mcp_dispatch rejection.
const retentionToolNamePrefix = "recall_absent_tool_"

// TestInvocationLogRetention_CapEnforcedOverWire drives more unknown-tool
// rejections than the env-var cap through a single logging-on subprocess, then
// asserts via testkit.ReadInvocationLogStateDir that the invocation_log holds
// EXACTLY retentionCap rows and that those rows are the NEWEST by id — i.e. the
// final retentionCap calls in issue order — with each survivor's tool name
// matching its issuing call. The cap is imposed solely by
// config.InvocationLogCapEnvVar on the subprocess; the test edits no code
// constant to change the bound.
func TestInvocationLogRetention_CapEnforcedOverWire(t *testing.T) {
	t.Parallel()
	mt := startMCPServeEnv(t, []string{
		config.QueryLogEnvVar + "=" + config.QueryLogOn,
		config.InvocationLogCapEnvVar + "=" + strconv.Itoa(retentionCap),
	})
	ctx := context.Background()

	// Issue retentionCap+retentionOverflow unknown-tool calls, each with a
	// distinct attempted name, recording the names in issue order. Every call
	// returns an error (unknown tool), which is the row-producing condition.
	total := retentionCap + retentionOverflow
	issued := make([]string, total)
	for i := 0; i < total; i++ {
		name := fmt.Sprintf("%s%d", retentionToolNamePrefix, i)
		issued[i] = name
		res, err := callToolRaw(t, mt.Session, name, map[string]any{})
		if err == nil && (res == nil || !res.IsError) {
			t.Fatalf("call %d (%q): expected an unknown-tool rejection, got no error and non-error result",
				i, name)
		}
	}

	rows, err := testkit.ReadInvocationLogStateDir(ctx, mt.StateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}

	// Count is exactly the cap: the table never exceeds retentionCap despite
	// total > retentionCap calls (SR-6.2).
	if len(rows) != retentionCap {
		t.Fatalf("invocation_log has %d row(s), want exactly the cap %d after %d calls",
			len(rows), retentionCap, total)
	}

	// Survivors are the newest by id: rows come back id-ascending, so the
	// retentionCap survivors must be the FINAL retentionCap names in issue
	// order (the oldest retentionOverflow were evicted oldest-first).
	wantSurvivors := issued[total-retentionCap:]
	for i, row := range rows {
		if i > 0 && row.ID <= rows[i-1].ID {
			t.Errorf("rows not strictly id-ascending at index %d: id %d follows id %d",
				i, row.ID, rows[i-1].ID)
		}
		if !row.ToolName.Valid {
			t.Errorf("survivor %d: tool_name is NULL; an MCP dispatch row must carry the attempted name", i)
			continue
		}
		if row.ToolName.String != wantSurvivors[i] {
			t.Errorf("survivor %d: tool_name = %q, want %q (newest-by-id survivors must be the last-issued calls)",
				i, row.ToolName.String, wantSurvivors[i])
		}
	}
}

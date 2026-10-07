package testkit

// The degraded connector-deployment serve helper (PRD Q31, SR-14.4): a
// JSONL connector deployment served by the real `recall serve` on the
// TEI tier, against a FakeTEIServer and a FakeLlamaServer the caller
// owns, so a test can take the embedder down and bring it back while
// serve runs. The embedder-outage acceptance tests (the
// connector-deployment row of test/acceptance/status_embedder_down_test.go
// and the outage catch-up test) share it.
//
// # What it reuses
//
// The deployment is a MatrixDeployment (visibility_matrix_harness.go):
// the visibility matrix's prepared state directory (the JSONL main
// fixture loaded as JSONLInstance by an in-process cycle, every
// admin-only population added, every embed and chunk queue drained with
// the existing fakes), the JSONL source file its connectors.yaml names,
// a secrets file holding a run-time admin secret, and serve running
// ConnectorsSingleCycle at ConnectorsServeCycleInterval. Every runner,
// caller, append and wait of the matrix applies unchanged: Query,
// QueryPages, Annotate, Posters, PosterOn, Status, AppendScript,
// WaitNextCycle, Admin, Caller, and the CLI harness.
//
// # What it adds
//
//   - The TEI tier: serve and every CLI child get the fake tier cleared
//     (config.EmbedderEnvVar empty) and config.TEIEndpointEnvVar set to
//     the caller's FakeTEIServer, and config.LLMEndpointEnvVar set to the
//     caller's FakeLlamaServer (it wins over the matrix's own chunker
//     fake, which then sits idle).
//   - The visibility mode: enforced under the accepted bot's own roster
//     fixture (DegradedAcceptedBot.Visibility()), or disabled
//     (VisibilityDisabled, enforce: false) with Disabled set.
//   - The accepted-bot declaration (AcceptedBot): DegradedAcceptedBot,
//     the roster's bot with a fresh membership, whose VisibleTokens and
//     VisibleConversations are the expectation under enforcement.
//
// # The embedder at start
//
// StartDegradedDeployment turns the FakeTEIServer's health switch off
// (SetHealthy(false)) before serve starts and leaves it off: the
// deployment starts degraded. That is also what lets serve start at
// all: the prepared state's model_config.yaml and active model name the
// fake tier's model, not FakeTEIServer.ModelID, and serve's startup
// model check skips only an unreachable backend. Once serve runs, a
// test flips SetHealthy and FakeTEIServer.SetEmbedOutage freely: no
// model check runs again, and the embed worker writes the fake's
// vectors under the prepared active model. The embed-outage control is
// the caller's to set, before or after the start.
//
// Start waits, as MatrixDeployment.Start does, for a successful
// connector cycle serve ran after it started, so the membership
// snapshots are fresh and the accepted bot reads its member
// conversations.
//
// Everything is owned by tb; deployments share nothing, so callers run
// with t.Parallel(). The helper itself adds no distinctive literal.
//
// # The outage catch-up fixture
//
// The outage catch-up test (test/acceptance/
// embedder_outage_catchup_test.go) appends DegradedScriptOutageMessages
// during an embed outage: a run of DegradedOutageRunLen messages in
// JSONLChannelOne, one of the accepted bot's member conversations,
// alternating between bot one and the human a minute apart, starting
// DegradedOutageRunStartMinute fixture minutes in (hours after every
// prepared message, so the run is the conversation's newest messages and
// its own chunk span). Each text carries DegradedOutageToken, a token no
// other fixture text carries, and the conversation's own token
// (JSONLTokenChannelOne), as every JSONL message of a conversation does.
// The token carries the JSONL fixture's name stem and the message IDs
// its message-ID prefix, so the SR-10.1 deny-set covers both.
// PendingWorkStatuses is the per-item read of the pending work the run
// enqueues.

import (
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/store"
)

// DegradedOutageToken is the distinctive token of every message of
// DegradedScriptOutageMessages and of no other fixture text.
const DegradedOutageToken = "corvantinemonsoon"

// The outage run's shape (see the file comment).
const (
	// DegradedOutageRunLen is the number of messages in the run: more
	// than one, so the chunker folds them into a chunk.
	DegradedOutageRunLen = 4

	// DegradedOutageRunStartMinute is the run's first fixture minute
	// (JSONLMessageTime).
	DegradedOutageRunStartMinute = 240
)

// degradedOutageMessageID is the run's i-th message ID (0-based), under
// the JSONL message-ID prefix.
func degradedOutageMessageID(i int) string {
	return fmt.Sprintf("%s8%d", jsonlMessagePrefix, i)
}

// degradedOutageRecords builds the run's message records, oldest first.
func degradedOutageRecords() []JSONLRecord {
	out := make([]JSONLRecord, 0, DegradedOutageRunLen)
	for i := 0; i < DegradedOutageRunLen; i++ {
		author, text := JSONLBotOne, DegradedOutageToken+" relay outage log on "+JSONLTokenChannelOne
		if i%2 == 1 {
			author, text = JSONLHuman, "reply to the "+DegradedOutageToken+" outage log on "+JSONLTokenChannelOne
		}
		out = append(out, JSONLRecord{
			Kind:         jsonl.KindMessage,
			Conversation: JSONLChannelOne,
			ID:           degradedOutageMessageID(i),
			Author:       author,
			TS:           JSONLMessageTime(DegradedOutageRunStartMinute + i),
			Text:         text,
		})
	}
	return out
}

// DegradedScriptOutageMessages is the outage run (see the file comment).
var DegradedScriptOutageMessages = JSONLScript{Name: "outage-messages", Records: degradedOutageRecords()}

// DegradedOutageExternalIDs are the external IDs of the run's items in
// JSONLInstance, oldest first.
func DegradedOutageExternalIDs() []string {
	out := make([]string, 0, DegradedOutageRunLen)
	for _, r := range DegradedScriptOutageMessages.Records {
		out = append(out, JSONLExternalID(r.Conversation, r.ID))
	}
	return out
}

// PendingWorkStatuses returns the status ("pending", "in_progress",
// "done" or "failed") of every pending-work row of kind whose payload
// names (source, externalID), in enqueue order. It is PendingRowsFor
// with each row's status, for a test that tells work still waiting from
// work finished.
func PendingWorkStatuses(tb testing.TB, s *store.Store, kind coretype.PendingKind, source, externalID string) []string {
	tb.Helper()
	return pendingWorkStatusesFor(tb, "testkit.PendingWorkStatuses", s, kind, source, externalID)
}

// DegradedAcceptedBot is the caller DegradedDeployment.AcceptedBot
// declares: bot one, reading while its snapshots are fresh.
var DegradedAcceptedBot = RosterBotFresh

// DegradedDeploymentOptions configures StartDegradedDeployment.
type DegradedDeploymentOptions struct {
	// TEI is the embedder serve's TEI tier points at. Required.
	TEI *FakeTEIServer

	// Llama is the chunker serve points at. Required.
	Llama *FakeLlamaServer

	// Disabled writes visibility.yaml with enforce: false
	// (VisibilityDisabled) instead of DegradedAcceptedBot's enforced
	// fixture.
	Disabled bool
}

// DegradedDeployment is a running degraded connector deployment. The
// embedded MatrixDeployment carries the serve harness (Serve), the state
// directory (StateDir), the JSONL source path for appends (SourcePath,
// or AppendScript, which also waits for the next cycle) and every matrix
// runner.
type DegradedDeployment struct {
	*MatrixDeployment

	// TEI and Llama are the caller's fakes serve points at.
	TEI   *FakeTEIServer
	Llama *FakeLlamaServer

	// AcceptedBot declares DegradedAcceptedBot (a poster ID, as
	// CallerLiteral).
	AcceptedBot SurfaceCaller
}

// StartDegradedDeployment prepares a deployment (see the file comment),
// turns opts.TEI's health switch off, starts serve on the TEI tier
// against opts.TEI and opts.Llama, and waits for a successful cycle
// after the start. It fails tb when a fake is missing or serve does not
// come up.
func StartDegradedDeployment(tb testing.TB, opts DegradedDeploymentOptions) *DegradedDeployment {
	tb.Helper()
	if opts.TEI == nil || opts.Llama == nil {
		tb.Fatalf("testkit.StartDegradedDeployment: TEI and Llama fakes are required")
	}
	vis := DegradedAcceptedBot.Visibility()
	if opts.Disabled {
		vis = VisibilityDisabled()
	}
	d := StartVisibilityMatrix(tb, MatrixOptions{Visibility: &vis, NoStart: true})
	d.SetEnv(tb,
		config.EmbedderEnvVar+"=",
		config.TEIEndpointEnvVar+"="+opts.TEI.URL,
		config.LLMEndpointEnvVar+"="+opts.Llama.URL,
	)
	opts.TEI.SetHealthy(false)
	d.Start(tb)
	return &DegradedDeployment{
		MatrixDeployment: d,
		TEI:              opts.TEI,
		Llama:            opts.Llama,
		AcceptedBot:      d.Caller(DegradedAcceptedBot),
	}
}

package acceptance

// Reader DM visibility over the fake Slack Web API's DM family and the
// gate-derived Slack DM caller roster. Existing per-path runners exercise
// query modes and chunk legs, membership, posters, annotate and status on
// CLI and MCP. The roster includes Reader/person, Reader/Reader and group
// DMs, a person known only through a DM, and a known zero-visible bot.
//
// Lifecycle cases use the injected clock to fail, heal, remove or move a
// Reader. A healthy peer keeps shared DMs fresh; deselected stored data is
// retained for admin. Listing/client rules and the generic visibility
// matrix remain in their own suites. Served preparation drains queues and
// reserves a cycle-step margin before wall time for the served follow-up.
// Query/fetch snapshots cover channel names, all four kinds and hidden IDs.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

const (
	// slackDMCycleStep is the harness clock's step between two
	// in-process cycles: serve's default cycle_interval.
	slackDMCycleStep = config.DefaultConnectorCycleInterval

	// slackDMServedMaxAge is the served deployment's membership_max_age:
	// longer than the prepared span. Snapshot freshness is also checked
	// against wall time before serving.
	slackDMServedMaxAge = time.Hour

	// slackDMPageK is the result-count limit of every served page. The
	// 20,000-rune query budget can split a read before this limit.
	slackDMPageK = 100

	// slackDMLexicalK is the page size of the in-process lexical reads.
	slackDMLexicalK = 50

	// slackDMFollowUps is the number of follow-up messages posted in
	// each served roster DM, and slackDMFollowUpKey their key prefix.
	slackDMFollowUps   = 2
	slackDMFollowUpKey = "slack-dm-follow-up-"
)

// These DMs have no configured Reader among their members.
var slackDMNeverIncluded = []string{
	fakeslack.DMOwner, fakeslack.GroupDMOwner, fakeslack.DMSelf,
	fakeslack.DMBotOffAllowlist, fakeslack.DMBotUnknownFlag, fakeslack.DMBotIntegration,
	fakeslack.DMBotAdd, fakeslack.DMBotOnlyExcluded,
}

// slackDMDeployment is the served roster deployment and what its rows
// share.
type slackDMDeployment struct {
	sh  *testkit.SlackHarness
	srv *testkit.SlackServe
	// byID are the instance's stored items by internal ID; dmItems each
	// roster DM's items, by ID.
	byID    map[int64]coretype.Item
	dmItems map[string][]coretype.Item
	// nonexistentID is an internal ID no item has.
	nonexistentID int64
	// prepared is the instance's health when the preparation ended,
	// before serving.
	prepared core.ConnectorHealth
}

// prepareSlackDMDeployment prepares the roster deployment in process on
// a clock that ends at least one cycle step before the wall clock: cycles one
// cycle_interval apart over a full poster-refresh period (a full refresh
// at the start and one at its end), the queues drained; then serves the
// state. Cycle times are stored to the second, so the step left before
// the wall clock keeps serve's first cycle, which can end within a second
// of the preparation, recorded after it (waitSlackDMServedCycle).
func prepareSlackDMDeployment(t *testing.T) *slackDMDeployment {
	t.Helper()
	refresh := testkit.SlackDefaultSettings.PosterRefreshPeriod
	span := refresh + slackDMCycleStep
	// Allow the initial creation wait and a final cap wait in addition
	// to the refresh span and the cycle-step margin before wall time.
	clock := testkit.SlackPrepareClock(span + 2*slackconn.RateWindow + slackDMCycleStep)
	start := clock.Now()
	vis := testkit.SlackDMVisibility(slackDMServedMaxAge)
	h := testkit.Load(t, testkit.Options{
		Visibility: &vis,
		Slack: &testkit.SlackOptions{
			Fake:    testkit.SlackDMListFake(),
			Readers: testkit.SlackDMRosterReaders(),
			Clock:   clock,
			Cycles:  1,
		},
	})
	sh := h.Slack
	refreshAt := clock.Now()
	// Each DM family DM holds one message, and a single item is never a
	// chunk: two follow-ups by the partner, a microsecond apart, give each
	// roster DM a chunk for the chunk legs.
	for _, dm := range testkit.SlackDMRosterDMs {
		partner := testkit.SlackDMRosterBotPublic.Native
		if dm == fakeslack.DMBotPrivate {
			partner = testkit.SlackDMRosterBotPrivate.Native
		}
		for i := range slackDMFollowUps {
			key := fakeslack.MessageKey(slackDMFollowUpKey + dm + strconv.Itoa(i))
			sh.Fake.Post(t, fakeslack.Message{Key: key, Channel: dm, User: partner,
				Text: testkit.SlackDMToken(dm) + " " + fakeslack.MessageToken(key)})
		}
	}
	// Schedule from the completed initial refresh. Pacing sleeps count
	// toward elapsed time rather than accumulating on top of each step.
	for next := refreshAt.Add(slackDMCycleStep); !next.After(refreshAt.Add(span)); next = next.Add(slackDMCycleStep) {
		clock.Advance(max(0, next.Sub(clock.Now())))
		sh.Cycle(t)
	}
	fullAfterPeriod := false
	for _, rep := range sh.Reports {
		testkit.RequireSlackNoSecrets(t, sh, "prepared cycle report", rep)
		if rep.InstanceError != nil {
			t.Fatalf("premise: cycle at %s failed: %v", rep.Started, rep.InstanceError)
		}
		if rep.PosterRefresh == connector.PosterRefreshFull && !rep.Started.Before(refreshAt.Add(refresh)) {
			fullAfterPeriod = true
		}
	}
	if !fullAfterPeriod {
		t.Fatalf("premise: no full poster refresh ran a poster_refresh_period (%s) after the first cycle", refresh)
	}
	if last := sh.Reports[len(sh.Reports)-1]; !slices.Equal(last.Conversations, testkit.SlackDMRosterConversations()) {
		t.Fatalf("premise: the last prepared cycle included %v; want the roster's %v", last.Conversations, testkit.SlackDMRosterConversations())
	}
	sh.DrainQueues(t)

	d := &slackDMDeployment{sh: sh, byID: map[int64]coretype.Item{}, dmItems: map[string][]coretype.Item{}}
	for _, it := range sh.Items(t) {
		d.byID[it.ID] = it
		d.nonexistentID = max(d.nonexistentID, it.ID)
		if slices.Contains(testkit.SlackDMRosterDMs, it.Scope) {
			d.dmItems[it.Scope] = append(d.dmItems[it.Scope], it)
		}
	}
	d.nonexistentID += matrixNonexistentIDOffset
	for _, its := range d.dmItems {
		slices.SortFunc(its, func(a, b coretype.Item) int { return cmp.Compare(a.ID, b.ID) })
	}
	for _, dm := range testkit.SlackDMRosterDMs {
		if n := len(d.dmItems[dm]); n != 1+slackDMFollowUps {
			t.Fatalf("premise: DM %s holds %d stored items after backfill; want its message and %d follow-ups", dm, n, slackDMFollowUps)
		}
	}

	d.prepared, _ = sh.Health(t)
	if margin := time.Since(clock.Now()); margin < slackDMCycleStep {
		t.Fatalf("premise: prepared clock leaves %s before wall time; want at least one cycle step %s", margin, slackDMCycleStep)
	}
	for _, conv := range testkit.SlackDMRosterConversations() {
		snap, ok, err := sh.Instance().MembershipSnapshot(t.Context(), conv)
		if err != nil || !ok || !snap.LastAttemptOK || !snap.Complete || time.Since(snap.LastSuccessfulAt) >= slackDMServedMaxAge {
			t.Fatalf("premise: %s membership is not complete and fresh at wall time: %+v, present %v, err %v", conv, snap, ok, err)
		}
	}
	t.Logf("prepared roster advanced %s including pacing; wall-clock margin %s", clock.Now().Sub(start), time.Since(clock.Now()))
	srv, err := sh.ServeState(t, testkit.ServeOptions{Env: connectorServeEnv(t)})
	if err != nil {
		t.Fatalf("SlackHarness.ServeState: %v", err)
	}
	d.srv = srv
	t.Cleanup(func() { testkit.RequireSlackNoSecrets(t, sh, "serve output", srv.Output.String()) })
	return d
}

// TestSlackDM_ServedRoster serves the prepared roster deployment and
// runs the poster records and the member visibility group over it (see
// the file comment).
//
// Each subtest takes its own deadline once it runs (matrixContext): the
// groups are parallel subtests that wait for a free slot after this
// function returns, so a deadline set here would run down while they
// wait.
func TestSlackDM_ServedRoster(t *testing.T) {
	t.Parallel()
	d := prepareSlackDMDeployment(t)
	t.Run("conversation_snapshots", func(t *testing.T) {
		ids := slices.Sorted(maps.Keys(d.byID))
		ids = append(ids, d.nonexistentID)
		for _, caller := range []testkit.SlackDMRosterEntry{testkit.SlackDMRosterAdmin, testkit.SlackDMRosterBotPublic} {
			req := testkit.FetchRequest{IDs: &ids, Caller: d.srv.RosterCaller(t, caller)}
			rs, err := testkit.RunFetch(matrixContext(t), d.srv.ServeHarness, req)
			if err != nil {
				t.Fatal(err)
			}
			if err := testkit.CheckFetchEquivalence(rs); err != nil {
				t.Fatal(err)
			}
			res := rs[testkit.StatusSurfaceCLI]
			if res.Rejected() || res.Page.HasMore || len(res.Page.Changed) != 0 {
				t.Fatal("Slack fetch did not finish normally")
			}
			var found, missing []int64
			for _, id := range ids {
				it, exists := d.byID[id]
				if exists && caller.Sees(it.Scope) {
					found = append(found, id)
				} else {
					missing = append(missing, id)
				}
			}
			if !slices.Equal(res.Page.NotFound, missing) || len(res.Page.Messages) != len(found) {
				t.Fatal("hidden and missing Slack messages were not treated alike")
			}
			for i, m := range res.Page.Messages {
				name, kind := slackDMConversationSnapshot(t, d.byID[found[i]].Scope)
				if m.ItemID != found[i] || m.ConversationName != name || m.ConversationKind != kind {
					t.Fatal("Slack fetch snapshot differs from the fixture")
				}
			}
			if caller.Admin() {
				bridge := spawnRawBridge(t, d.srv.StateDir, d.srv.MCPPort, declareNamedVar(d.srv.Secrets.AdminSecret.Reveal()))
				bridge.callModernTool(t, "recall_status")
				rawFetch(t, bridge, req, res.Output)
			}
		}
	})

	t.Run("groups", func(t *testing.T) {
		t.Run("poster_records_follow_Reader_membership", func(t *testing.T) {
			t.Parallel()
			t.Run("users_info_record", func(t *testing.T) { assertSlackDMUsersInfo(t, d.srv.Fake) })
			t.Run("poster_list_and_get_as_admin", func(t *testing.T) { runSlackDMPosters(t, matrixContext(t), d) })
			t.Run("admin_status_has_no_never-included_DM_row", func(t *testing.T) { runSlackDMNeverIncludedRows(t, matrixContext(t), d) })
		})
		t.Run("DM_visible_to_its_members_only", func(t *testing.T) {
			t.Parallel()
			runSlackDMVisibility(t, d)
		})
	})
	t.Run("users_info_record_after_serving", func(t *testing.T) {
		waitSlackDMServedCycle(t, d)
		assertSlackDMUsersInfo(t, d.srv.Fake)
	})
}

// waitSlackDMServedCycle waits, up to slackCycleWaitTimeout, until serve
// has completed its own first cycle over the prepared state, with a full
// poster refresh (a new process's first): the instance's recorded last
// successful cycle and last full poster refresh both pass the
// preparation's.
func waitSlackDMServedCycle(t *testing.T, d *slackDMDeployment) {
	t.Helper()
	deadline := time.Now().Add(slackCycleWaitTimeout)
	for {
		h, ok := d.sh.Health(t)
		testkit.RequireSlackNoSecrets(t, d.sh, "served health", h)
		testkit.RequireSlackNoSecrets(t, d.sh, "serve output", d.srv.Output.String())
		if ok && h.LastSuccessfulCycleAt.After(d.prepared.LastSuccessfulCycleAt) &&
			h.LastFullPosterRefreshAt.After(d.prepared.LastFullPosterRefreshAt) {
			return
		}
		if time.Now().After(deadline) || t.Context().Err() != nil {
			t.Fatalf("premise: serve completed no cycle with a full poster refresh within %s; health %+v, prepared %+v\n--- serve output ---\n%s",
				slackCycleWaitTimeout, h, d.prepared, d.srv.Output.String())
		}
		time.Sleep(connectorPollInterval)
	}
}

// runSlackDMVisibility is the member visibility group. Phase 1 runs
// every read leg and the annotates by every caller but admin (admin
// only); phase 2, once phase 1 found nothing written, admin's
// annotates. Each subtest takes its own context once it runs
// (matrixContext), after any wait for a parallel slot.
func runSlackDMVisibility(t *testing.T, d *slackDMDeployment) {
	t.Run("reads", func(t *testing.T) {
		for _, e := range testkit.SlackDMRoster {
			t.Run(e.Name, func(t *testing.T) {
				t.Parallel()
				runSlackDMReads(t, d, e)
				t.Run("membership_reads", func(t *testing.T) { runSlackDMMembership(t, d, e) })
				t.Run("status_rows", func(t *testing.T) { runSlackDMStatusRows(t, matrixContext(t), d, e) })
				if !e.Admin() {
					runSlackDMAnnotate(t, d, e)
				}
			})
		}
	})
	t.Run("annotate_by_a_non-admin_caller_wrote_nothing", func(t *testing.T) {
		ctx := matrixContext(t)
		for _, dm := range testkit.SlackDMRosterDMs {
			if it := d.dmItems[dm][0]; hasRefusalTag(t, ctx, d.srv.StateDir, it) {
				t.Errorf("DM %s item %d carries %q after only non-admin callers annotated it", dm, it.ID, testkit.RefusalAnnotateTag)
			}
		}
	})
	t.Run("annotate_by_admin", func(t *testing.T) {
		for _, e := range testkit.SlackDMRoster {
			if e.Admin() {
				runSlackDMAnnotate(t, d, e)
			}
		}
	})
}

// ---------------------------------------------------------------------
// Poster records from Reader-visible conversations
// ---------------------------------------------------------------------

// assertSlackDMUsersInfo checks the fake's users.info record: the human
// DM partner was never asked about, while the mentioned user (mention
// resolution) and the person seen only in a Reader DM were,
// so the record is not empty by accident.
func assertSlackDMUsersInfo(t *testing.T, fake *fakeslack.Server) {
	t.Helper()
	if fake.UsersInfoAsked(fakeslack.UserDMPartner) {
		t.Errorf("users.info was asked about the human DM partner; record %v", fake.UsersInfoIDs())
	}
	for _, id := range []string{fakeslack.UserMentionResolved, fakeslack.UserDMNonBot} {
		if !fake.UsersInfoAsked(id) {
			t.Errorf("premise: users.info was never asked about %s; record %v", id, fake.UsersInfoIDs())
		}
	}
}

// runSlackDMPosters checks that a person seen only in a Reader DM has
// a record, while people/bots from unlisted DMs remain indistinguishable
// from nonexistent posters. Both surfaces use the existing poster runners.
func runSlackDMPosters(t *testing.T, ctx context.Context, d *slackDMDeployment) {
	admin := d.srv.RosterCaller(t, testkit.SlackDMRosterAdmin)
	absent := []string{fakeslack.UserDMPartner, fakeslack.UserDMBotIntegration}
	present := []string{fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate, fakeslack.UserDMBotRoster, fakeslack.UserMentionResolved, fakeslack.UserDMNonBot, fakeslack.UserDMBotAdd}
	for _, surface := range matrixSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Run("poster_list", func(t *testing.T) {
				req := testkit.PosterRequest{Op: testkit.PosterOpList, Source: ptr(testkit.ConnectorsInstanceWork), IncludeGone: ptr(true)}
				listed := map[string]bool{}
				for page := 0; ; page++ {
					if page == matrixMaxPosterPages {
						t.Fatalf("poster list: more than %d pages", matrixMaxPosterPages)
					}
					r := slackDMPoster(t, ctx, d, surface, req, admin)
					if r.Rejected() || r.Page == nil {
						t.Fatalf("poster list refused: %s", r.ErrText)
					}
					for _, p := range r.Page.Results {
						listed[p.ID] = true
					}
					if r.NextCursor() == "" {
						break
					}
					req = testkit.PosterRequest{Op: testkit.PosterOpList, Cursor: r.NextCursor()}
				}
				for _, id := range absent {
					if listed[testkit.SlackPosterID(id)] {
						t.Errorf("poster list holds %s", testkit.SlackPosterID(id))
					}
				}
				for _, id := range present {
					if !listed[testkit.SlackPosterID(id)] {
						t.Errorf("premise: poster list lacks %s; listed %v", testkit.SlackPosterID(id), slices.Sorted(maps.Keys(listed)))
					}
				}
			})
			t.Run("poster_get", func(t *testing.T) {
				unknownID := testkit.SlackPosterID(fakeslack.UserUnknown)
				unknown := slackDMPoster(t, ctx, d, surface, testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: unknownID}, admin)
				if !unknown.Rejected() {
					t.Fatalf("premise: poster get of %s, an ID no source knows, succeeded: %s", unknownID, unknown.Output)
				}
				for _, id := range absent {
					pid := testkit.SlackPosterID(id)
					r := slackDMPoster(t, ctx, d, surface, testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: pid}, admin)
					want := strings.ReplaceAll(unknown.ErrText, unknownID, pid)
					if !r.Rejected() || r.ErrText != want || len(r.Output) != 0 {
						t.Errorf("poster get %s: rejected %v, output %q, error %q; want only %q", pid, r.Rejected(), r.Output, r.ErrText, want)
					}
				}
				pid := testkit.SlackPosterID(fakeslack.UserDMNonBot)
				if r := slackDMPoster(t, ctx, d, surface, testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: pid}, admin); r.Rejected() || r.Record == nil || r.Record.ID != pid {
					t.Errorf("premise: poster get %s: %s%s; want its record", pid, r.Output, r.ErrText)
				}
			})
		})
	}
}

// matrixMaxPosterPages caps a poster-list walk.
const matrixMaxPosterPages = 64

// runSlackDMNeverIncludedRows reads admin status on both surfaces: no
// row for any never-included DM, and a row for each roster
// conversation, so the absence is not an empty status.
func runSlackDMNeverIncludedRows(t *testing.T, ctx context.Context, d *slackDMDeployment) {
	sts, err := slackDMStatuses(t, ctx, d, testkit.SlackDMRosterAdmin)
	if err != nil {
		t.Fatalf("admin status: %v", err)
	}
	for surface, st := range sts {
		rows := statusRowRefs(st)
		for _, dm := range slackDMNeverIncluded {
			if slices.Contains(rows, testkit.SlackConversationRef(dm)) {
				t.Errorf("%s: admin status has a row for the never-included DM %s", surface, dm)
			}
		}
		for _, c := range testkit.SlackDMRosterConversations() {
			if !slices.Contains(rows, testkit.SlackConversationRef(c)) {
				t.Errorf("premise: %s admin status lacks the row of %s; rows %v", surface, c, rows)
			}
		}
	}
}

// statusRowRefs returns the references of st's conversation rows, in
// order.
func statusRowRefs(st availability.Status) []string {
	out := []string{}
	for _, r := range st.Conversations {
		out = append(out, r.Ref)
	}
	return out
}

// ---------------------------------------------------------------------
// Member visibility: runners
// ---------------------------------------------------------------------

// slackDMRead is one surface's answer to a query.
type slackDMRead struct {
	page    *core.Page
	refused bool
	text    string
}

// slackDMQuery runs req on surface through the per-path query runners.
func slackDMQuery(t *testing.T, ctx context.Context, d *slackDMDeployment, surface string, req testkit.SurfaceRequest) slackDMRead {
	t.Helper()
	var raw string
	if surface == testkit.StatusSurfaceCLI {
		out, err := testkit.RunCLIQueryOutcome(ctx, d.srv.ServeHarness, req)
		testkit.RequireSlackNoSecrets(t, d.sh, "CLI query", out.Stdout+out.Stderr)
		testkit.RequireSlackNoSecrets(t, d.sh, "CLI query error", err)
		if err != nil {
			t.Fatalf("CLI query: %v", err)
		}
		if out.ExitCode != 0 {
			return slackDMRead{refused: true, text: slackDMCLIRefusal(out)}
		}
		raw = out.Stdout
	} else {
		res, err := testkit.RunMCPQueryResult(ctx, d.srv.ServeHarness, req)
		testkit.RequireSlackNoSecrets(t, d.sh, "MCP query", res)
		testkit.RequireSlackNoSecrets(t, d.sh, "MCP query error", err)
		if err != nil {
			t.Fatalf("MCP query: %v", err)
		}
		raw = mcpTextContent(res)
		if res.IsError {
			return slackDMRead{refused: true, text: raw}
		}
	}
	var p core.Page
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatalf("%s query: decode page: %v\n%s", surface, err, raw)
	}
	for _, env := range p.Results {
		name, kind := slackDMConversationSnapshot(t, env.Scope)
		if env.ConversationName != name || env.ConversationKind != kind {
			t.Fatal("Slack query snapshot differs from the fixture")
		}
		for _, list := range [][]coretype.Constituent{env.Constituents, env.MatchedConstituents} {
			for _, c := range list {
				if c.ConversationName != name || c.ConversationKind != kind {
					t.Fatal("Slack query constituent snapshot differs from the fixture")
				}
			}
		}
	}
	return slackDMRead{page: &p}
}

func slackDMConversationSnapshot(t *testing.T, scope string) (string, string) {
	t.Helper()
	switch scope {
	case fakeslack.ChannelPublic:
		return fakeslack.ChannelPublicName, string(ingest.ConversationPublicChannel)
	case fakeslack.ChannelPrivate:
		return fakeslack.ChannelPrivateName, string(ingest.ConversationPrivateChannel)
	case fakeslack.GroupDMBots:
		return "", string(ingest.ConversationGroupDM)
	default:
		if !slices.Contains(testkit.SlackDMRosterDMs, scope) {
			t.Fatalf("unknown roster conversation %s", scope)
		}
		return "", string(ingest.ConversationDM)
	}
}

// slackDMWalk runs req on surface and follows every cursor with the
// same declaration; every page must be accepted.
func slackDMWalk(t *testing.T, ctx context.Context, d *slackDMDeployment, surface string, req testkit.SurfaceRequest) []*core.Page {
	t.Helper()
	var pages []*core.Page
	for len(pages) < matrixMaxPages {
		r := slackDMQuery(t, ctx, d, surface, req)
		if r.refused {
			t.Fatalf("%s read refused: %q", surface, r.text)
		}
		pages = append(pages, r.page)
		if !r.page.HasMore || r.page.NextCursor == nil {
			return pages
		}
		req = testkit.SurfaceRequest{Cursor: *r.page.NextCursor, Caller: req.Caller}
	}
	t.Fatalf("%s read: more than %d pages", surface, matrixMaxPages)
	return nil
}

// matrixMaxPages caps a query walk.
const matrixMaxPages = 64

// slackDMCLIRefusal is a refused CLI outcome's bare text: its last stderr
// line without the CLI prefix.
func slackDMCLIRefusal(out testkit.CLIOutcome) string {
	lines := strings.Split(strings.TrimRight(out.Stderr, "\n"), "\n")
	return strings.TrimPrefix(lines[len(lines)-1], testkit.CLIRefusalPrefix)
}

// slackDMPoster runs a poster request as c on surface.
func slackDMPoster(t *testing.T, ctx context.Context, d *slackDMDeployment, surface string, req testkit.PosterRequest, c testkit.SurfaceCaller) testkit.PosterResult {
	t.Helper()
	run := testkit.RunCLIPosterCaller
	if surface == testkit.StatusSurfaceMCP {
		run = testkit.RunMCPPosterCaller
	}
	r, err := run(ctx, d.srv.ServeHarness, req, c)
	testkit.RequireSlackNoSecrets(t, d.sh, "poster output", string(r.Output)+r.ErrText)
	testkit.RequireSlackNoSecrets(t, d.sh, "poster error", err)
	if err != nil {
		t.Fatalf("%s poster %s: %v", surface, req.Op, err)
	}
	return r
}

// reached returns the conversations (native IDs) and item IDs of every
// constituent of pages, failing t on an item the deployment does not
// hold.
func (d *slackDMDeployment) reached(t *testing.T, pages ...*core.Page) (convs []string, items map[int64]bool) {
	t.Helper()
	items = map[int64]bool{}
	for _, p := range pages {
		for _, env := range p.Results {
			for _, c := range env.Constituents {
				it, ok := d.byID[c.ItemID]
				if !ok {
					t.Fatalf("a read reached item %d, which the prepared deployment does not hold", c.ItemID)
				}
				items[c.ItemID] = true
				convs = append(convs, it.Scope)
			}
		}
	}
	slices.Sort(convs)
	return slices.Compact(convs), items
}

// ---------------------------------------------------------------------
// Member visibility: legs
// ---------------------------------------------------------------------

// runSlackDMReads retains each scoped/unscoped mode and chunk leg. Each
// read uses both surfaces, comparing complete pages before fixture assertions.
func runSlackDMReads(t *testing.T, d *slackDMDeployment, e testkit.SlackDMRosterEntry) {
	c := d.srv.RosterCaller(t, e)
	visible := e.Visible()
	for _, mode := range testkit.MatrixModes {
		t.Run(string(mode), func(t *testing.T) {
			if mode == coretype.RetrievalModeBrowse {
				t.Run("unscoped_browse", func(t *testing.T) {
					t.Parallel()
					k := slackDMPageK
					pages := slackDMWalkBoth(t, matrixContext(t), d, testkit.SurfaceRequest{Mode: string(mode), K: &k, Caller: c})
					if convs, _ := d.reached(t, pages...); !slices.Equal(convs, visible) {
						t.Errorf("unscoped browse reached %v; want exactly the roster set %v", convs, visible)
					}
				})
			}
			for _, dm := range testkit.SlackDMRosterDMs {
				t.Run(dm, func(t *testing.T) {
					t.Parallel()
					ctx := matrixContext(t)
					k := slackDMPageK
					if mode == coretype.RetrievalModeBrowse {
						k = slackDMFollowUps // three messages require a continuation
					}
					sees := e.Sees(dm)
					want := map[int64]bool{}
					if sees {
						want = itemIDs(d.dmItems[dm]...)
					}
					scoped := testkit.SurfaceRequest{Mode: string(mode), K: &k, Source: testkit.ConnectorsInstanceWork, Scope: dm, Caller: c}
					if mode != coretype.RetrievalModeBrowse {
						scoped.Text = testkit.SlackDMToken(dm)
					}
					pages := slackDMWalkBoth(t, ctx, d, scoped)
					if convs, items := d.reached(t, pages...); !maps.Equal(items, want) {
						t.Errorf("read scoped to DM %s reached conversations %v, items %v; want items %v", dm, convs, slices.Sorted(maps.Keys(items)), slices.Sorted(maps.Keys(want)))
					}
					if mode == coretype.RetrievalModeBrowse {
						if sees && len(pages) < 2 {
							t.Error("visible DM browse did not exercise a continuation")
						}
						return
					}
					t.Run(slackDMChunkLeg(mode), func(t *testing.T) {
						chunks := chunkEnvelopes(pages)
						if got := len(chunks.Results) > 0; got != sees {
							t.Errorf("DM %s chunk envelopes reached %v; want %v", dm, got, sees)
						}
						if convs, _ := d.reached(t, chunks); len(convs) > 0 && !slices.Equal(convs, []string{dm}) {
							t.Errorf("DM %s chunk envelopes reached %v", dm, convs)
						}
					})
					unscoped := testkit.SurfaceRequest{Mode: string(mode), K: &k, Text: testkit.SlackDMToken(dm), Caller: c}
					convs, _ := d.reached(t, slackDMWalkBoth(t, ctx, d, unscoped)...)
					if extra := slices.DeleteFunc(slices.Clone(convs), func(x string) bool { return slices.Contains(visible, x) }); len(extra) > 0 {
						t.Errorf("unscoped read of DM %s's token reached %v outside the roster set %v", dm, extra, visible)
					}
					if mode == coretype.RetrievalModeLexical && slices.Contains(convs, dm) != sees {
						t.Errorf("unscoped lexical read of DM %s's token reached %v; want the DM reached %v", dm, convs, sees)
					}
				})
			}
		})
	}
}

// slackDMWalkBoth compares the same settled read, including every cursor
// page, while slackDMWalk carries the caller through each continuation.
func slackDMWalkBoth(t *testing.T, ctx context.Context, d *slackDMDeployment, req testkit.SurfaceRequest) []*core.Page {
	t.Helper()
	cli := slackDMWalk(t, ctx, d, testkit.StatusSurfaceCLI, req)
	mcp := slackDMWalk(t, ctx, d, testkit.StatusSurfaceMCP, req)
	if len(cli) != len(mcp) {
		t.Fatalf("query page counts differ: CLI %d, MCP %d", len(cli), len(mcp))
	}
	for i := range cli {
		if err := testkit.CheckEquivalence(map[string]*core.Page{testkit.StatusSurfaceCLI: cli[i], testkit.StatusSurfaceMCP: mcp[i]}, equivEpsilon); err != nil {
			t.Errorf("query page %d differs: %v", i, err)
		}
	}
	return cli
}

// slackDMChunkLeg names the chunk leg of a ranked mode, as the matrix
// does.
func slackDMChunkLeg(mode coretype.RetrievalMode) string {
	switch mode {
	case coretype.RetrievalModeLexical:
		return "chunk_lexical_leg"
	case coretype.RetrievalModeSemantic:
		return "chunk_semantic_leg"
	}
	return "both_chunk_legs"
}

// runSlackDMMembership reads both membership operations as e on both
// surfaces: each roster DM's members match its fixture roster for a
// caller who sees it, and otherwise a page byte-identical to a
// nonexistent conversation's; each DM party's conversations are its
// roster set within e's. Each subtest takes its own context once it runs
// (matrixContext).
func runSlackDMMembership(t *testing.T, d *slackDMDeployment, e testkit.SlackDMRosterEntry) {
	c := d.srv.RosterCaller(t, e)
	parties := map[string][]string{}
	for _, party := range testkit.SlackDMRoster {
		for _, dm := range party.DMs {
			parties[dm] = append(parties[dm], party.PosterID())
		}
	}
	for _, members := range parties {
		slices.Sort(members)
	}
	t.Run("conversation_members", func(t *testing.T) {
		ctx := matrixContext(t)
		nonexistent := map[string]testkit.PosterResult{}
		for _, s := range matrixSurfaces {
			nonexistent[s] = slackDMPoster(t, ctx, d, s, membersOf(testkit.SlackConversationRef(testkit.NonexistentConversation)), c)
		}
		for _, dm := range testkit.SlackDMRosterDMs {
			for _, surface := range matrixSurfaces {
				t.Run(dm+"/"+surface, func(t *testing.T) {
					t.Parallel()
					ctx := matrixContext(t)
					r := slackDMPoster(t, ctx, d, surface, membersOf(testkit.SlackConversationRef(dm)), c)
					if r.Rejected() {
						t.Fatalf("refused %q", r.ErrText)
					}
					got := slices.Sorted(slices.Values(r.MembershipKeys()))
					if !e.Sees(dm) {
						if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{"invisible": r, "nonexistent": nonexistent[surface]}); err != nil {
							t.Errorf("members of a DM the caller cannot see differ from a nonexistent conversation's: %v", err)
						}
						return
					}
					if !slices.Equal(got, parties[dm]) {
						t.Errorf("members %v; want exactly the DM's roster members %v", got, parties[dm])
					}
				})
			}
		}
	})
	t.Run("poster_conversations", func(t *testing.T) {
		for _, party := range []testkit.SlackDMRosterEntry{testkit.SlackDMRosterOwner, testkit.SlackDMRosterBotPublic, testkit.SlackDMRosterBotPrivate, testkit.SlackDMRosterPerson} {
			want := []string{}
			for _, conv := range party.Visible() {
				if e.Sees(conv) {
					want = append(want, testkit.SlackConversationRef(conv))
				}
			}
			slices.Sort(want)
			for _, surface := range matrixSurfaces {
				t.Run(party.PosterID()+"/"+surface, func(t *testing.T) {
					t.Parallel()
					r := slackDMPoster(t, matrixContext(t), d, surface, conversationsOf(party.PosterID()), c)
					if r.Rejected() {
						t.Fatalf("refused %q", r.ErrText)
					}
					if r.NextCursor() != "" {
						t.Fatalf("page has a cursor; want every entry on one page")
					}
					if got := slices.Sorted(slices.Values(r.MembershipKeys())); !slices.Equal(got, want) {
						t.Errorf("conversations %v; want the party's roster set within the caller's %v", got, want)
					}
				})
			}
		}
	})
}

// runSlackDMStatusRows reads status as e on both surfaces: the caller
// block (admin, or accepted as e's poster seeing as many conversations
// as rows) and rows exactly e's roster set.
func runSlackDMStatusRows(t *testing.T, ctx context.Context, d *slackDMDeployment, e testkit.SlackDMRosterEntry) {
	sts, err := slackDMStatuses(t, ctx, d, e)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	want := e.VisibleRefs()
	for _, surface := range matrixSurfaces {
		t.Run(surface, func(t *testing.T) {
			st, ok := sts[surface]
			if !ok {
				t.Fatalf("no %s status", surface)
			}
			switch {
			case st.Caller == nil:
				t.Fatalf("no caller block")
			case e.Admin():
				if st.Caller.State != availability.CallerAdmin {
					t.Errorf("caller block %+v; want admin", st.Caller)
				}
			case st.Caller.State != availability.CallerAccepted || st.Caller.CallerPoster == nil ||
				st.Caller.PosterID != e.PosterID() || st.Caller.VisibleConversations != len(want):
				t.Errorf("caller block %+v; want accepted as %s seeing %d conversations", st.Caller, e.PosterID(), len(want))
			}
			if got := statusRowRefs(st); !slices.Equal(got, want) {
				t.Errorf("rows %v; want exactly %v", got, want)
			}
		})
	}
}

// slackDMStatuses preserves status parity and scans every raw retry sample.
func slackDMStatuses(t *testing.T, ctx context.Context, d *slackDMDeployment, e testkit.SlackDMRosterEntry) (map[string]availability.Status, error) {
	t.Helper()
	raw := readJSONStatusUntilProbesAnswer(t, ctx, d.srv.ServeHarness, d.srv.RosterCaller(t, e), e.Name, d.sh.SecretsForScan()...)
	statuses := map[string]availability.Status{}
	for surface, b := range raw {
		testkit.RequireSlackNoSecrets(t, d.sh, "status output", string(b))
		var st availability.Status
		if err := json.Unmarshal(b, &st); err != nil {
			return nil, err
		}
		statuses[surface] = st
	}
	return statuses, testkit.CheckStatusEquivalence(statuses)
}

// slackDMAnnotateForm is one way annotate names a DM item, with the
// reference of the same form no item answers to.
type slackDMAnnotateForm struct {
	name        string
	ref         func(coretype.Item) testkit.RefusalAnnotate
	nonexistent func(t *testing.T, d *slackDMDeployment, it coretype.Item) testkit.RefusalAnnotate
}

var slackDMAnnotateForms = []slackDMAnnotateForm{
	{
		name: "annotate_by_internal_ID",
		ref:  testkit.AnnotateByID,
		nonexistent: func(_ *testing.T, d *slackDMDeployment, _ coretype.Item) testkit.RefusalAnnotate {
			return testkit.RefusalAnnotate{ItemID: d.nonexistentID}
		},
	},
	{
		name: "annotate_by_external_ID",
		ref:  testkit.AnnotateByExternalID,
		nonexistent: func(t *testing.T, _ *slackDMDeployment, it coretype.Item) testkit.RefusalAnnotate {
			ext := strings.Replace(it.ExternalID, it.Scope, testkit.NonexistentConversation, 1)
			if ext == it.ExternalID {
				t.Fatalf("external ID %q does not name its conversation %s", it.ExternalID, it.Scope)
			}
			return testkit.RefusalAnnotate{Source: string(it.Source), ExternalID: ext}
		},
	},
}

// slackDMAnnotate annotates a as c on surface and returns whether it
// was refused and the refusal's bare text.
func slackDMAnnotate(t *testing.T, ctx context.Context, d *slackDMDeployment, surface string, a testkit.RefusalAnnotate, c testkit.SurfaceCaller) (refused bool, text string) {
	t.Helper()
	if surface == testkit.StatusSurfaceCLI {
		out, err := testkit.RunCLIAnnotateOutcome(ctx, d.srv.ServeHarness, a, c)
		testkit.RequireSlackNoSecrets(t, d.sh, "CLI annotate", out.Stdout+out.Stderr)
		testkit.RequireSlackNoSecrets(t, d.sh, "CLI annotate error", err)
		if err != nil {
			t.Fatalf("CLI annotate: %v", err)
		}
		if out.ExitCode == 0 {
			return false, ""
		}
		return true, slackDMCLIRefusal(out)
	}
	res, err := testkit.RunMCPAnnotateResult(ctx, d.srv.ServeHarness, a, c)
	testkit.RequireSlackNoSecrets(t, d.sh, "MCP annotate", res)
	testkit.RequireSlackNoSecrets(t, d.sh, "MCP annotate error", err)
	if err != nil {
		t.Fatalf("MCP annotate: %v", err)
	}
	return res.IsError, mcpTextContent(res)
}

// runSlackDMAnnotate annotates each roster DM's first item by both forms
// as e on both surfaces. Annotate is admin only: admin's annotate
// is accepted and writes the tag; every other caller, whether it sees
// the DM or not, gets exactly "admin caller required", the same text as
// for the nonexistent reference of the same form. Each DM and surface is
// a parallel subtest on a context it takes once it runs (matrixContext).
func runSlackDMAnnotate(t *testing.T, d *slackDMDeployment, e testkit.SlackDMRosterEntry) {
	c := d.srv.RosterCaller(t, e)
	for _, form := range slackDMAnnotateForms {
		t.Run(form.name, func(t *testing.T) {
			for _, dm := range testkit.SlackDMRosterDMs {
				for _, surface := range matrixSurfaces {
					t.Run(dm+"/"+surface, func(t *testing.T) {
						t.Parallel()
						ctx := matrixContext(t)
						it := d.dmItems[dm][0]
						refused, text := slackDMAnnotate(t, ctx, d, surface, form.ref(it), c)
						if e.Admin() {
							if refused {
								t.Errorf("admin annotate of DM item %d refused: %q", it.ID, text)
							} else if !hasRefusalTag(t, ctx, d.srv.StateDir, it) {
								t.Errorf("admin annotate of DM item %d wrote no %q", it.ID, testkit.RefusalAnnotateTag)
							}
							return
						}
						noneRefused, noneText := slackDMAnnotate(t, ctx, d, surface, form.nonexistent(t, d, it), c)
						if !refused || text != core.RefusalAdminCallerRequired {
							t.Errorf("annotate of DM item %d (sees it: %v): refused %v, text %q; want %q",
								it.ID, e.Sees(dm), refused, text, core.RefusalAdminCallerRequired)
						}
						if !noneRefused || noneText != text {
							t.Errorf("annotate of a nonexistent reference: refused %v, text %q; want the same %q", noneRefused, noneText, text)
						}
					})
				}
			}
		})
	}
}

// ---------------------------------------------------------------------
// Reader availability and ordinary deselection
// ---------------------------------------------------------------------

// slackDMStopCase changes only the public Reader's availability or one
// membership. excluded is derived from the roster's Reader memberships.
type slackDMStopCase struct {
	name     string
	excluded []string
	stop     func(t *testing.T, sh *testkit.SlackHarness)
	heal     bool
}

func TestSlackDM_StopsQualifying(t *testing.T) {
	t.Parallel()
	publicOnly := slices.DeleteFunc(testkit.SlackDMRosterBotPublic.Visible(), func(c string) bool { return testkit.SlackDMRosterBotPrivate.Sees(c) })
	cases := []slackDMStopCase{
		{
			name:     "Reader_revoked_then_rotated",
			excluded: publicOnly,
			stop: func(t *testing.T, sh *testkit.SlackHarness) {
				sh.Fake.RevokeNamedToken(t, testkit.SecretsTokenKey)
			},
			heal: true,
		},
		{
			name:     "Reader_removed_from_configuration",
			excluded: publicOnly,
			stop: func(t *testing.T, sh *testkit.SlackHarness) {
				sh.RestartWithInstance(t, testkit.SlackReaders(testkit.SecretsTokenKeyOther))
			},
		},
		{
			name:     "Reader_leaves_channel_but_keeps_DMs",
			excluded: testkit.SlackDMRosterBotPublic.Channels,
			stop: func(t *testing.T, sh *testkit.SlackHarness) {
				sh.Fake.RemoveMember(t, fakeslack.ChannelPublic, fakeslack.UserDMBotPublic)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runSlackDMStopCase(t, tc)
		})
	}
}

func runSlackDMStopCase(t *testing.T, tc slackDMStopCase) {
	maxAge := config.DefaultMembershipMaxAge
	vis := testkit.SlackDMVisibility(maxAge)
	h := testkit.Load(t, testkit.Options{
		Visibility: &vis,
		Slack: &testkit.SlackOptions{
			Fake: testkit.SlackDMListFake(), Readers: testkit.SlackDMRosterReaders(),
			Clock:  testkit.SlackPrepareClock(maxAge + ingest.AuthRetryInterval + 5*slackDMCycleStep),
			Cycles: 1,
		},
	})
	sh := h.Slack
	cycle := func() connector.CycleReport {
		sh.Clock.Advance(slackDMCycleStep)
		rep := sh.Cycle(t)
		testkit.RequireSlackNoSecrets(t, sh, "cycle report", rep)
		if rep.InstanceError != nil {
			t.Fatalf("cycle at %s failed: %v", rep.Started, rep.InstanceError)
		}
		return rep
	}
	if rep := cycle(); !slices.Equal(rep.Conversations, testkit.SlackDMRosterConversations()) {
		t.Fatalf("premise: selected %v; want the complete roster", rep.Conversations)
	}
	assertSlackDMRosterAccess(t, sh, nil)
	stored := map[string]int64{}
	for _, conv := range testkit.SlackDMRosterConversations() {
		stored[conv] = sh.StoredCount(t, conv)
		if stored[conv] == 0 {
			t.Fatalf("premise: %s has no stored data", conv)
		}
	}
	lastSnapshot := map[string]time.Time{}
	for _, conv := range tc.excluded {
		snap, ok, err := sh.Instance().MembershipSnapshot(t.Context(), conv)
		if err != nil || !ok || !snap.Complete || !snap.LastAttemptOK {
			t.Fatalf("premise: %s has no successful membership: present %v, err %v", conv, ok, err)
		}
		lastSnapshot[conv] = snap.LastSuccessfulAt
	}

	tc.stop(t, sh)
	wantSelected := slices.DeleteFunc(testkit.SlackDMRosterConversations(), func(c string) bool { return slices.Contains(tc.excluded, c) })
	if rep := cycle(); !slices.Equal(rep.Conversations, wantSelected) {
		t.Fatalf("selected %v after Reader change; want %v", rep.Conversations, wantSelected)
	}
	// Deselection neither deletes data nor invalidates a still-fresh snapshot.
	for conv, last := range lastSnapshot {
		if age := sh.Clock.Now().Sub(last); age >= maxAge {
			t.Fatalf("premise: %s already stale (%s)", conv, age)
		}
	}
	assertSlackDMRosterAccess(t, sh, nil)
	requests := map[string]map[string]int{}
	for _, conv := range tc.excluded {
		requests[conv] = testkit.SlackConversationRequests(sh.Fake, conv)
	}
	peerBefore := testkit.SlackConversationRequests(sh.Fake, fakeslack.DMBotPrivate)
	// One explicit age advance exercises expiry; no wall-clock wait or retry loop.
	sh.Clock.Advance(maxAge + slackDMCycleStep)
	if rep := cycle(); !slices.Equal(rep.Conversations, wantSelected) {
		t.Fatalf("selected %v while stale; want %v", rep.Conversations, wantSelected)
	}
	for conv, before := range requests {
		if after := testkit.SlackConversationRequests(sh.Fake, conv); !maps.Equal(after, before) {
			t.Errorf("deselected %s received requests: %v then %v", conv, before, after)
		}
		snap, ok, err := sh.Instance().MembershipSnapshot(t.Context(), conv)
		if err != nil || !ok || !snap.LastSuccessfulAt.Equal(lastSnapshot[conv]) {
			t.Errorf("deselected %s refreshed membership: %+v, present %v, err %v", conv, snap, ok, err)
		}
	}
	if after := testkit.SlackConversationRequests(sh.Fake, fakeslack.DMBotPrivate); after[fakeslack.MethodConversationsHistory] <= peerBefore[fakeslack.MethodConversationsHistory] {
		t.Errorf("healthy Reader's DM stopped polling: %v then %v", peerBefore, after)
	}
	st := sh.AdminStatus(t)
	testkit.RequireSlackNoSecrets(t, sh, "admin status", st)
	wantRows := make([]string, 0, len(wantSelected))
	for _, conv := range wantSelected {
		wantRows = append(wantRows, testkit.SlackConversationRef(conv))
	}
	if rows := statusRowRefs(st); !slices.Equal(rows, wantRows) {
		t.Errorf("admin status rows %v; want selected conversations %v", rows, wantRows)
	}
	// Includes both Readers on the shared DM/group, the DM-only person,
	// unrelated/zero-visible bots and admin, which keeps every stored message.
	assertSlackDMRosterAccess(t, sh, tc.excluded)

	if tc.heal {
		replacement := testkit.NewSlackBotToken(t)
		sh.Fake.AcceptBotToken(t, fakeslack.Token{Value: replacement.Reveal(), Name: "recovered-reader",
			TeamID: fakeslack.TeamID, UserID: fakeslack.UserDMBotPublic})
		sh.RotateReaderToken(t, testkit.SecretsTokenKey, replacement)
		sh.Clock.Advance(ingest.AuthRetryInterval)
		if rep := cycle(); !slices.Equal(rep.Conversations, testkit.SlackDMRosterConversations()) {
			t.Fatalf("healed Reader selected %v; want the complete roster", rep.Conversations)
		}
		if sh.Fake.TokenCount("recovered-reader", fakeslack.MethodAuthTest) == 0 {
			t.Errorf("replacement credential was not authenticated")
		}
		assertSlackDMRosterAccess(t, sh, nil)
	}
	for conv, before := range stored {
		if after := sh.StoredCount(t, conv); after != before {
			t.Errorf("%s stored count changed from %d to %d without a source change", conv, before, after)
		}
	}
	testkit.RequireSlackNoSecrets(t, sh, "request counts", sh.RequestCounts(t))
	testkit.RequireSlackNoSecrets(t, sh, "Reader reports", sh.Connector.CredentialReports())
}

// Another instance retains its own data and caller scope when the work
// Reader fails, including a channel ID deliberately shared by both workspaces.
func TestSlackDM_WorkspaceIsolation(t *testing.T) {
	t.Parallel()
	vis := testkit.SlackDMVisibility(config.DefaultMembershipMaxAge)
	h := testkit.Load(t, testkit.Options{
		Visibility: &vis,
		Slack: &testkit.SlackOptions{
			Fake:      fakeslack.Options{Scenario: ptr(fakeslack.BotScenario())},
			Instances: testkit.SlackTwoWorkspaceInstances(), Cycles: 1,
		},
	})
	work := h.Slack.ForInstance(t, testkit.ConnectorsInstanceWork)
	home := h.Slack.ForInstance(t, testkit.ConnectorsInstanceHome)
	work.Clock.Advance(slackDMCycleStep)
	work.CycleAll(t)
	workCaller := work.RosterCaller(testkit.SlackDMRosterBotPublic)
	homeCaller := core.DeclareCaller(testkit.ConnectorsInstanceHome + ":" + fakeslack.BotWorkspaceUser)
	admin := work.RosterCaller(testkit.SlackDMRosterAdmin)
	assertHome := func() {
		t.Helper()
		for conv, text := range map[string]string{
			fakeslack.BotWorkspaceChannel: fakeslack.TokenPublic,
			fakeslack.ChannelPublic:       fakeslack.BotWorkspaceSharedText,
		} {
			if !slackDMFinds(t, home, homeCaller, text, conv) {
				t.Errorf("home Reader lost its own conversation %s", conv)
			}
			if slackDMFinds(t, home, workCaller, text, conv) {
				t.Errorf("work Reader reached home conversation %s", conv)
			}
		}
		for _, conv := range testkit.SlackDMRosterBotPublic.DMs {
			if slackDMFinds(t, work, homeCaller, testkit.SlackDMToken(conv), conv) {
				t.Errorf("home Reader reached work DM %s", conv)
			}
		}
	}
	assertHome()
	if !slackDMFinds(t, work, workCaller, testkit.SlackDMToken(fakeslack.DMNonBot), fakeslack.DMNonBot) {
		t.Fatal("premise: work Reader cannot read its person DM")
	}
	stored := work.StoredCount(t, fakeslack.DMNonBot)
	homeStored := home.Items(t)
	before := home.Fake.TokenCount(testkit.SecretsTokenKeyOther, fakeslack.MethodConversationsHistory)
	work.Fake.RevokeNamedToken(t, testkit.SecretsTokenKey)
	work.Clock.Advance(config.DefaultMembershipMaxAge + slackDMCycleStep)
	reports := work.CycleAll(t)
	testkit.RequireSlackNoSecrets(t, work, "workspace cycle reports", reports)
	if reports[testkit.ConnectorsInstanceWork].InstanceError == nil || reports[testkit.ConnectorsInstanceHome].InstanceError != nil {
		t.Fatalf("expected only work to fail: %+v", reports)
	}
	assertHome()
	if after := home.Fake.TokenCount(testkit.SecretsTokenKeyOther, fakeslack.MethodConversationsHistory); after <= before {
		t.Errorf("home Reader stopped fetching: %d then %d", before, after)
	}
	if got := slices.Sorted(maps.Keys(home.Items(t))); !slices.Equal(got, slices.Sorted(maps.Keys(homeStored))) {
		t.Errorf("home stored items changed after another instance failed")
	}
	if slackDMFinds(t, work, workCaller, testkit.SlackDMToken(fakeslack.DMNonBot), fakeslack.DMNonBot) {
		t.Error("work Reader retained access after its membership expired")
	}
	if !slackDMFinds(t, work, admin, testkit.SlackDMToken(fakeslack.DMNonBot), fakeslack.DMNonBot) || work.StoredCount(t, fakeslack.DMNonBot) != stored {
		t.Error("work's stored person DM was lost after Reader failure")
	}
}

// assertSlackDMRosterAccess derives expectations from the fixture, while
// LexicalAs derives the actual decision from the production caller gate.
func assertSlackDMRosterAccess(t *testing.T, sh *testkit.SlackHarness, excluded []string) {
	t.Helper()
	for _, e := range testkit.SlackDMRoster {
		for _, conv := range testkit.SlackDMRosterConversations() {
			got := slackDMFinds(t, sh, sh.RosterCaller(e), testkit.SlackDMToken(conv), conv)
			if want := e.Sees(conv, excluded...); got != want {
				t.Errorf("%s sees %s: %v; want %v", e.Name, conv, got, want)
			}
		}
	}
}

// slackDMFinds reports whether caller's in-process lexical read of
// token reaches an item of conversation; a caller refusal reaches
// nothing.
func slackDMFinds(t *testing.T, sh *testkit.SlackHarness, caller core.CallerDeclaration, token, conversation string) bool {
	t.Helper()
	envs, err := sh.LexicalAs(t, caller, token, slackDMLexicalK)
	testkit.RequireSlackNoSecrets(t, sh, "lexical output", envs)
	testkit.RequireSlackNoSecrets(t, sh, "lexical error", err)
	var refusal *core.AccessRefusalError
	if errors.As(err, &refusal) {
		return false
	}
	if err != nil {
		t.Fatalf("lexical read of %s: %v", conversation, err)
	}
	for _, env := range envs {
		if env.Scope == conversation {
			return true
		}
	}
	return false
}

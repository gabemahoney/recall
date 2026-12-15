package acceptance

// Slack DMs end to end (included and excluded DMs), over the fake Slack Web API's DM
// family (testkit.SlackDMListFake) and the Slack DM caller roster
// (testkit/slack_dm_roster.go). The Tests bullets covered:
//
//   - "the human partner never looked up and absent from `recall poster
//     list`", TestSlackDM_ServedRoster's
//     AC2_human_partner_never_looked_up group: after backfill, a full
//     poster-refresh period on the injected clock and mention
//     resolution, the fake's users.info record never holds the human DM
//     partner (fakeslack.UserDMPartner), while it does hold the
//     mentioned user and the non-bot on dm_bots_add (a selection
//     lookup); `recall poster list` and `poster get`, as admin on both
//     surfaces, show neither the human partner, nor the integration-style
//     bot, nor that non-bot (so no lookup made a poster), each `get`
//     answering exactly as an ID no source knows; admin status, on both
//     surfaces, has no row for any never-included DM (the human DM, both
//     group DMs, the bot-to-bot DM, the self-DM and the DMs of every
//     excluded bot).
//   - "a DM is visible to its two members only, through the
//     matrix machinery", TestSlackDM_ServedRoster's
//     DM_visible_to_its_two_members_only group: on the roster
//     deployment (two qualifying DM bots and a third in-channel bot with
//     no DM) served by a real serve, per roster caller, read leg and
//     surface, through the per-path runners: browse, lexical,
//     semantic and hybrid scoped to each DM and unscoped, the chunk legs
//     of lexical, semantic and hybrid, annotate by internal and by
//     external ID, the status rows and both membership reads. Each DM's
//     token is reached by its partner bot, the token owner and admin,
//     and by no other caller (an empty page, no status row, a members
//     page byte-identical to a nonexistent conversation's); no read
//     reaches a conversation outside the caller's roster set; a DM's
//     members are exactly its two parties. Annotate is admin only
//     Admin annotates every DM item, and every other caller,
//     the DM's own parties included, gets exactly "admin caller
//     required", the same text as for a nonexistent item, with nothing
//     written. Expectations come from the roster, never from recall
//     output.
//   - "a DM that stops qualifying", TestSlackDM_StopsQualifying, in
//     process on the harness clock: the partner reported human (its bot
//     flag lands at a full poster refresh), the bot leaving every
//     allowlisted channel, and the bot dropped from dm_bots_only at a
//     restart. Each: the fake receives no further request naming the DM
//     while the other DM is still polled, the DM leaves admin's status
//     rows, nothing is deleted (its stored count holds and admin still
//     finds its token), the token owner (and the bot, where it is still
//     a bot) still finds it until the DM's membership passes
//     membership_max_age, and after that only admin does.
//
// Not here: which DMs each configuration includes and which partners
// are looked up (the selection matrix in internal/ingest/slack/
// slackconn), the DM config keys (internal/config), the generic
// visibility rule over every caller state (visibility_matrix_test.go).
//
// The served test prepares its state in process (testkit.
// SlackPrepareClock and SlackHarness.ServeState), so no step waits on
// real time but the last: the users.info record checked again once
// serve has completed its own first cycle (a full poster refresh); it
// serves one deployment for both groups.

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

	// slackDMPageK is the page size of every served read: larger than
	// any result, so a read is one page.
	slackDMPageK = 100

	// slackDMLexicalK is the page size of the in-process lexical reads.
	slackDMLexicalK = 50

	// slackDMFollowUps is the number of follow-up messages posted in
	// each served roster DM, and slackDMFollowUpKey their key prefix.
	slackDMFollowUps   = 2
	slackDMFollowUpKey = "slack-dm-follow-up-"

	// slackDMMaxCycles bounds every in-process wait for a cycle outcome.
	slackDMMaxCycles = 40
)

// slackDMNeverIncluded are the DM family's DMs the served deployment
// never includes: the human DM, both group DMs, the bot-to-bot DM, the
// self-DM and the DMs of every bot the rule excludes there.
var slackDMNeverIncluded = []string{
	fakeslack.DMOwner, fakeslack.GroupDMOwner, fakeslack.GroupDMBots, fakeslack.DMBotToBot, fakeslack.DMSelf,
	fakeslack.DMBotOffAllowlist, fakeslack.DMBotUnknownFlag, fakeslack.DMBotIntegration, fakeslack.DMBotAdd,
	fakeslack.DMNonBot, fakeslack.DMBotOnlyExcluded,
}

// slackDMServedInstance is the served deployment's instance: the
// roster's (dm_bots_only the two partner bots) with the non-bot on
// dm_bots_add, so selection looks the non-bot up and excludes it.
func slackDMServedInstance() []testkit.SlackInstanceOption {
	return append(testkit.SlackDMRosterInstance(), testkit.SlackDMBotsAdd(fakeslack.UserDMNonBot))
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
			Fake:     testkit.SlackDMListFake(),
			Instance: slackDMServedInstance(),
			Clock:    clock,
			Cycles:   1,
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
	return d
}

// TestSlackDM_ServedRoster serves the prepared roster deployment and
// runs the AC 2 group and the two-member visibility group over it (see
// the file comment).
//
// Each subtest takes its own deadline once it runs (matrixContext): the
// groups are parallel subtests that wait for a free slot after this
// function returns, so a deadline set here would run down while they
// wait.
func TestSlackDM_ServedRoster(t *testing.T) {
	t.Parallel()
	d := prepareSlackDMDeployment(t)

	t.Run("groups", func(t *testing.T) {
		t.Run("AC2_human_partner_never_looked_up", func(t *testing.T) {
			t.Parallel()
			t.Run("users_info_record", func(t *testing.T) { assertSlackDMUsersInfo(t, d.srv.Fake) })
			t.Run("poster_list_and_get_as_admin", func(t *testing.T) { runSlackDMPosterAbsence(t, matrixContext(t), d) })
			t.Run("admin_status_has_no_never-included_DM_row", func(t *testing.T) { runSlackDMNeverIncludedRows(t, matrixContext(t), d) })
		})
		t.Run("DM_visible_to_its_two_members_only", func(t *testing.T) {
			t.Parallel()
			runSlackDMVisibility(t, d)
		})
	})
	t.Run("AC2_users_info_record_after_serving", func(t *testing.T) {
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

// runSlackDMVisibility is the two-member visibility group. Phase 1 runs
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
// AC 2: the human partner is never looked up
// ---------------------------------------------------------------------

// assertSlackDMUsersInfo checks the fake's users.info record: the human
// DM partner was never asked about, while the mentioned user (mention
// resolution) and the non-bot on dm_bots_add (a selection lookup) were,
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

// runSlackDMPosterAbsence lists every poster of the instance and gets
// the human partner, the integration-style bot and the looked-up non-bot,
// as admin on both surfaces: none is listed and each get answers as an
// ID no source knows; the partner bots and the mentioned user are
// listed and a partner bot's get succeeds, so the reads are not empty
// by accident.
func runSlackDMPosterAbsence(t *testing.T, ctx context.Context, d *slackDMDeployment) {
	admin := d.srv.RosterCaller(t, testkit.SlackDMRosterAdmin)
	absent := []string{fakeslack.UserDMPartner, fakeslack.UserDMBotIntegration, fakeslack.UserDMNonBot}
	present := []string{fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate, fakeslack.UserDMBotRoster, fakeslack.UserMentionResolved}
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
				pid := testkit.SlackPosterID(fakeslack.UserDMBotPublic)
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
	sts, err := statusUntilProbesAnswer(t, ctx, d.srv.ServeHarness, d.srv.RosterCaller(t, testkit.SlackDMRosterAdmin), connectorBlockMissing)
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
// Two-member visibility: runners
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
		if err != nil {
			t.Fatalf("CLI query: %v", err)
		}
		if out.ExitCode != 0 {
			return slackDMRead{refused: true, text: slackDMCLIRefusal(out)}
		}
		raw = out.Stdout
	} else {
		res, err := testkit.RunMCPQueryResult(ctx, d.srv.ServeHarness, req)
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
	return slackDMRead{page: &p}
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
// Two-member visibility: legs
// ---------------------------------------------------------------------

// runSlackDMReads reads every query leg as e on both surfaces: for each
// roster DM, a read of each mode scoped to it (the ranked modes with its
// token) reaches exactly its items when e sees it and an empty page
// otherwise, the chunk legs of the ranked modes likewise; unscoped, a
// browse walk reaches exactly e's roster conversations, a lexical read
// of a DM's token reaches the DM exactly when e sees it, and no read
// reaches a conversation outside e's roster set. Each mode and surface is
// a parallel subtest on a context it takes once it runs (matrixContext).
func runSlackDMReads(t *testing.T, d *slackDMDeployment, e testkit.SlackDMRosterEntry) {
	c := d.srv.RosterCaller(t, e)
	visible := e.Visible()
	for _, mode := range testkit.MatrixModes {
		t.Run(string(mode), func(t *testing.T) {
			for _, surface := range matrixSurfaces {
				t.Run(surface, func(t *testing.T) {
					t.Parallel()
					ctx := matrixContext(t)
					k := slackDMPageK
					if mode == coretype.RetrievalModeBrowse {
						convs, _ := d.reached(t, slackDMWalk(t, ctx, d, surface, testkit.SurfaceRequest{Mode: string(mode), K: &k, Caller: c})...)
						if !slices.Equal(convs, visible) {
							t.Errorf("unscoped browse reached %v; want exactly the roster set %v", convs, visible)
						}
					}
					for _, dm := range testkit.SlackDMRosterDMs {
						sees := e.Sees(dm)
						want := map[int64]bool{}
						if sees {
							want = itemIDs(d.dmItems[dm]...)
						}
						scoped := testkit.SurfaceRequest{Mode: string(mode), K: &k, Source: testkit.ConnectorsInstanceWork, Scope: dm, Caller: c}
						if mode != coretype.RetrievalModeBrowse {
							scoped.Text = testkit.SlackDMToken(dm)
						}
						pages := slackDMWalk(t, ctx, d, surface, scoped)
						if convs, items := d.reached(t, pages...); !maps.Equal(items, want) {
							t.Errorf("read scoped to DM %s reached conversations %v, items %v; want items %v", dm, convs, slices.Sorted(maps.Keys(items)), slices.Sorted(maps.Keys(want)))
						}
						if mode != coretype.RetrievalModeBrowse {
							t.Run(slackDMChunkLeg(mode)+"_"+dm, func(t *testing.T) {
								chunks := chunkEnvelopes(pages)
								if got := len(chunks.Results) > 0; got != sees {
									t.Errorf("DM %s chunk envelopes reached %v; want %v", dm, got, sees)
								}
								if convs, _ := d.reached(t, chunks); len(convs) > 0 && !slices.Equal(convs, []string{dm}) {
									t.Errorf("DM %s chunk envelopes reached %v", dm, convs)
								}
							})
							unscoped := testkit.SurfaceRequest{Mode: string(mode), K: &k, Text: testkit.SlackDMToken(dm), Caller: c}
							convs, _ := d.reached(t, slackDMWalk(t, ctx, d, surface, unscoped)...)
							if extra := slices.DeleteFunc(slices.Clone(convs), func(x string) bool { return slices.Contains(visible, x) }); len(extra) > 0 {
								t.Errorf("unscoped read of DM %s's token reached %v outside the roster set %v", dm, extra, visible)
							}
							if mode == coretype.RetrievalModeLexical && slices.Contains(convs, dm) != sees {
								t.Errorf("unscoped lexical read of DM %s's token reached %v; want the DM reached %v", dm, convs, sees)
							}
						}
					}
				})
			}
		})
	}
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
// surfaces: each roster DM's members are exactly its two parties for a
// caller who sees it, and otherwise a page byte-identical to a
// nonexistent conversation's; each DM party's conversations are its
// roster set within e's. Each subtest takes its own context once it runs
// (matrixContext).
func runSlackDMMembership(t *testing.T, d *slackDMDeployment, e testkit.SlackDMRosterEntry) {
	c := d.srv.RosterCaller(t, e)
	parties := map[string][]string{
		fakeslack.DMBotPublic:  {testkit.SlackPosterID(fakeslack.UserOwner), testkit.SlackPosterID(fakeslack.UserDMBotPublic)},
		fakeslack.DMBotPrivate: {testkit.SlackPosterID(fakeslack.UserOwner), testkit.SlackPosterID(fakeslack.UserDMBotPrivate)},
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
						t.Errorf("members %v; want exactly the DM's two parties %v", got, parties[dm])
					}
				})
			}
		}
	})
	t.Run("poster_conversations", func(t *testing.T) {
		for _, party := range []testkit.SlackDMRosterEntry{testkit.SlackDMRosterOwner, testkit.SlackDMRosterBotPublic, testkit.SlackDMRosterBotPrivate} {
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
	sts, err := statusUntilProbesAnswer(t, ctx, d.srv.ServeHarness, d.srv.RosterCaller(t, e), connectorBlockMissing)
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
		if err != nil {
			t.Fatalf("CLI annotate: %v", err)
		}
		if out.ExitCode == 0 {
			return false, ""
		}
		return true, slackDMCLIRefusal(out)
	}
	res, err := testkit.RunMCPAnnotateResult(ctx, d.srv.ServeHarness, a, c)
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
// A DM that stops qualifying
// ---------------------------------------------------------------------

// slackDMStopCase is one way the DM with fakeslack.UserDMBotPublic stops
// qualifying.
type slackDMStopCase struct {
	name string
	// stop makes the DM stop qualifying.
	stop func(t *testing.T, sh *testkit.SlackHarness)
	// atFullRefresh reports that the change reaches the stored poster
	// record only at a full poster refresh, so the DM must stay
	// included until one has run.
	atFullRefresh bool
	// botStaysBot reports that the partner is still a bot caller after
	// stop, so its own access follows the DM's membership.
	botStaysBot bool
	// botControl is a conversation the partner still sees once its DM
	// is stale ("" for none).
	botControl string
}

// TestSlackDM_StopsQualifying runs each way a DM stops qualifying in
// process on the harness clock (see the file comment), one roster
// deployment each, cycles one cycle_interval apart.
func TestSlackDM_StopsQualifying(t *testing.T) {
	t.Parallel()
	cases := []slackDMStopCase{
		{
			name: "partner_reported_human",
			stop: func(t *testing.T, sh *testkit.SlackHarness) {
				sh.Fake.SetBotFlag(t, fakeslack.UserDMBotPublic, fakeslack.BotFlagFalse)
			},
			atFullRefresh: true,
		},
		{
			name: "bot_leaves_every_allowlisted_channel",
			stop: func(t *testing.T, sh *testkit.SlackHarness) {
				for _, ch := range testkit.SlackDMRosterBotPublic.Channels {
					sh.Fake.RemoveMember(t, ch, fakeslack.UserDMBotPublic)
				}
			},
			botStaysBot: true,
		},
		{
			name: "bot_dropped_from_dm_bots_only_at_a_restart",
			stop: func(t *testing.T, sh *testkit.SlackHarness) {
				sh.RestartWithInstance(t, testkit.SlackDMBotsOnly(fakeslack.UserDMBotPrivate))
			},
			botStaysBot: true,
			botControl:  fakeslack.ChannelPublic,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runSlackDMStopCase(t, tc)
		})
	}
}

// runSlackDMStopCase runs one stop case (see the file comment).
func runSlackDMStopCase(t *testing.T, tc slackDMStopCase) {
	dm, other := fakeslack.DMBotPublic, fakeslack.DMBotPrivate
	vis := testkit.SlackDMVisibility(0)
	maxAge := config.DefaultMembershipMaxAge
	h := testkit.Load(t, testkit.Options{
		Visibility: &vis,
		Slack: &testkit.SlackOptions{
			Fake:     testkit.SlackDMListFake(),
			Instance: testkit.SlackDMRosterInstance(),
			Cycles:   1,
		},
	})
	sh := h.Slack
	owner, bot, admin := sh.RosterCaller(testkit.SlackDMRosterOwner), sh.RosterCaller(testkit.SlackDMRosterBotPublic), sh.RosterCaller(testkit.SlackDMRosterAdmin)
	token := testkit.SlackDMToken(dm)
	// cycle advances the clock one step and runs a cycle.
	cycle := func() connector.CycleReport {
		sh.Clock.Advance(slackDMCycleStep)
		rep := sh.Cycle(t)
		if rep.InstanceError != nil {
			t.Fatalf("cycle at %s failed: %v", rep.Started, rep.InstanceError)
		}
		return rep
	}
	// lastSnapshot is when the DM's membership was last refreshed.
	var lastSnapshot time.Time
	note := func(rep connector.CycleReport) connector.CycleReport {
		if slices.Contains(rep.MembershipRefreshed, dm) {
			lastSnapshot = rep.Started
		}
		return rep
	}

	// Premise: both DMs included and polled; every party and admin
	// finds the DM.
	for i := 0; ; i++ {
		if i == slackDMMaxCycles {
			t.Fatalf("premise: the roster DMs were never both included")
		}
		if rep := note(cycle()); slices.Contains(rep.Conversations, dm) && slices.Contains(rep.Conversations, other) {
			break
		}
	}
	before := testkit.SlackConversationRequests(sh.Fake, dm)
	note(cycle())
	if polled := testkit.SlackConversationRequests(sh.Fake, dm); polled[fakeslack.MethodConversationsHistory] <= before[fakeslack.MethodConversationsHistory] {
		t.Fatalf("premise: an included DM's history is not read every cycle: %v then %v", before, polled)
	}
	for name, c := range map[string]core.CallerDeclaration{"token owner": owner, "partner bot": bot, "admin": admin} {
		if !slackDMFinds(t, sh, c, token, dm) {
			t.Fatalf("premise: the %s does not find the included DM's token", name)
		}
	}
	stored := sh.StoredCount(t, dm)

	tc.stop(t, sh)
	fullRefresh := false
	for i := 0; ; i++ {
		if i == slackDMMaxCycles {
			t.Fatalf("the DM was still included after %d cycles", slackDMMaxCycles)
		}
		rep := note(cycle())
		if !slices.Contains(rep.Conversations, dm) {
			if tc.atFullRefresh && !fullRefresh {
				t.Fatalf("the DM stopped qualifying before a full poster refresh recorded the change")
			}
			break
		}
		fullRefresh = fullRefresh || rep.PosterRefresh == connector.PosterRefreshFull
	}
	deselected := testkit.SlackConversationRequests(sh.Fake, dm)
	otherBefore := testkit.SlackConversationRequests(sh.Fake, other)
	for range 2 {
		if rep := note(cycle()); slices.Contains(rep.Conversations, dm) || !slices.Contains(rep.Conversations, other) {
			t.Fatalf("a later cycle included %v; want the other DM %s and not %s", rep.Conversations, other, dm)
		}
	}

	t.Run("no_longer_polled", func(t *testing.T) {
		if after := testkit.SlackConversationRequests(sh.Fake, dm); !maps.Equal(after, deselected) {
			t.Errorf("requests naming the DM went from %v to %v after it stopped qualifying; want none", deselected, after)
		}
		if after := testkit.SlackConversationRequests(sh.Fake, other); after[fakeslack.MethodConversationsHistory] <= otherBefore[fakeslack.MethodConversationsHistory] {
			t.Errorf("premise: the other DM's history reads did not grow: %v then %v", otherBefore, after)
		}
	})
	t.Run("leaves_the_status_rows", func(t *testing.T) {
		rows := statusRowRefs(sh.AdminStatus(t))
		if slices.Contains(rows, testkit.SlackConversationRef(dm)) || !slices.Contains(rows, testkit.SlackConversationRef(other)) {
			t.Errorf("admin status rows %v; want %s's row and none for %s", rows, other, dm)
		}
	})
	t.Run("nothing_deleted", func(t *testing.T) {
		if got := sh.StoredCount(t, dm); got != stored {
			t.Errorf("the DM's stored count went from %d to %d", stored, got)
		}
		if !slackDMFinds(t, sh, admin, token, dm) {
			t.Errorf("admin no longer finds the DM's token")
		}
	})
	t.Run("parties_keep_access_until_membership_max_age", func(t *testing.T) {
		if age := sh.Clock.Now().Sub(lastSnapshot); age > maxAge {
			t.Fatalf("premise: the DM's membership is already %s old", age)
		}
		if !slackDMFinds(t, sh, owner, token, dm) {
			t.Errorf("the token owner lost the DM before its membership went stale")
		}
		if tc.botStaysBot && !slackDMFinds(t, sh, bot, token, dm) {
			t.Errorf("the partner bot lost its DM before its membership went stale")
		}
	})

	for !sh.Clock.Now().After(lastSnapshot.Add(maxAge + slackDMCycleStep)) {
		note(cycle())
	}
	t.Run("only_admin_after_membership_max_age", func(t *testing.T) {
		if !slackDMFinds(t, sh, admin, token, dm) {
			t.Errorf("admin no longer finds the stale DM's token")
		}
		if slackDMFinds(t, sh, owner, token, dm) {
			t.Errorf("the token owner still finds the DM after its membership went stale")
		}
		if slackDMFinds(t, sh, bot, token, dm) {
			t.Errorf("the partner bot still finds the DM after its membership went stale")
		}
		if !slackDMFinds(t, sh, owner, testkit.SlackDMToken(other), other) {
			t.Errorf("premise: the token owner does not find the other, still included DM")
		}
		if tc.botControl != "" && !slackDMFinds(t, sh, bot, testkit.SlackDMToken(tc.botControl), tc.botControl) {
			t.Errorf("premise: the partner bot does not find %s, which it is still in", tc.botControl)
		}
		if got := sh.StoredCount(t, dm); got != stored {
			t.Errorf("the DM's stored count went from %d to %d", stored, got)
		}
	})
}

// slackDMFinds reports whether caller's in-process lexical read of
// token reaches an item of conversation; a caller refusal reaches
// nothing.
func slackDMFinds(t *testing.T, sh *testkit.SlackHarness, caller core.CallerDeclaration, token, conversation string) bool {
	t.Helper()
	envs, err := sh.LexicalAs(t, caller, token, slackDMLexicalK)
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

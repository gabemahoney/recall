package acceptance

// The Topic caller-identity matrix over the real binaries: `recall topic usage` as a one-shot
// CLI child and recall_topic_usage over a real `recall serve`, one
// deployment state at a time, every row compared with
// testkit.CheckTopicEquivalence and then with the roster's expectation
// (CallerRosterEntry.TopicExpectation, computed from fixture constants).
//
// Groups, by top-level test:
//
//   - TestTopicIdentity_EnforcedRoster (one deployment per
//     testkit.MatrixRosterGroups group of CallerRoster and
//     CallerRosterNotRecognized): every entry on both surfaces. A refused
//     entry gets exactly "accepted caller identity required" with or
//     without `owner`; an accepted bot reads exactly its own seeded
//     figures (zeros when it has none), `intent` changing nothing, and
//     supplying `owner` (another bot, the empty string or itself) gets
//     "admin caller required"; admin without `owner` gets the
//     owner-required text, with a malformed one the well-formedness text,
//     with a well-formed unknown one zeros and with a seeded one that
//     owner's figures.
//   - TestTopicIdentity_RosterOtherStates: representative caller classes in disabled
//     mode, with no visibility.yaml, in open mode (every entry refused)
//     and under a config error (one-shot CLI only: serve refuses to
//     start; only admin proceeds). The unresolved state has no real
//     binary equivalent and stays a unit-level row.
//   - TestTopicIdentity_RefusalBytesIdenticalAcrossCauses: nothing
//     declared, an unknown poster, a wrong secret, open mode and a config
//     error leave byte-identical outcomes on each surface, echoing no
//     declaration and no owner.
//   - TestTopicIdentity_OutcomeIgnoresVisibilityConfig:
//     with human_callers fixed, grants, denies, membership_max_age and
//     enforce change no caller's outcome, for usage and for search.
//   - TestTopicIdentity_AdminSecretAsOwnerAndRotation: the admin secret
//     (MCP) and a wrong strong secret (CLI) named as `owner` are only a
//     malformed owner, and after the secrets file changes MCP keeps the
//     admin secret serve started with while the CLI follows the file on
//     each call.
//
// The reads join each entry's row: a refused entry gets the same refusal
// from get, list, owners and search as from usage, an accepted bot gets
// "admin caller required" from owners and from `owner` on any of the four,
// and admin gets the missing-owner refusal from search.
// TestTopicIdentity_SearchBotsDoNotShareTopics is II-5.
// The admin-side reads are topics_admin_test.go's.
//
// The alias add and alias remove join the add roster's rows the way remove and
// delete do (checkTopicAliasRosterEntry, both operations in
// TestTopicIdentity_AddIgnoresVisibilityConfig), and
// TestTopicIdentity_AliasOfAnotherBotsKeyFindsNothing is II-5 for them.
//
// Seeded figures are written into the served state directory through
// testkit.SeedTopicUsageStateDir after serve started. The bridge's
// refusal of an undeclared recall_topic_usage is in mcp_stdio_test.go.
//
// Not covered here: the usage figures against custom caps, the help text,
// the advertised schema, raw argument decoding and availability
// (topics_parity_test.go); the rejection rows (invocation_log_*_test.go,
// mcp_invocation_log_test.go, mcp_stdio_dispatch_test.go); serve's
// database probe going down (cmd/recall/serve_topic_closure_test.go: the
// real binary cannot be driven there).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// topicStepTimeout bounds one operation that has no bound of its own, or
// one wait, from that operation's or wait's own start.
const topicStepTimeout = 2 * time.Minute

// topicStepCtx bounds one operation that has no bound of its own (a
// state-directory read, an in-process store or core call, a direct SDK
// call), passed directly to that operation. A Topic test never holds one
// across operations: setup, restarts, waits and earlier calls would spend
// a later operation's allowance. The test holds t.Context() instead, and
// each operation under it bounds itself: the testkit runners bound every
// one-shot CLI child (testkit.SurfaceCallTimeout) and every MCP dial and
// call, and every wait has its own wall-clock deadline.
func topicStepCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
	t.Cleanup(cancel)
	return ctx
}

// topicRuntimeValue is a fresh distinctive value for an argument, never a
// literal.
func topicRuntimeValue(t testing.TB, prefix string) string {
	t.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return prefix + hex.EncodeToString(b)
}

// seedTopicOwners writes every fixture owner's usage figures into the
// state directory of a deployment that may be serving.
func seedTopicOwners(t testing.TB, stateDir string) {
	t.Helper()
	for _, s := range testkit.TopicUsageSeeds {
		testkit.SeedTopicUsageStateDir(t, stateDir, s.Owner, s.Usage)
	}
}

// topicUsageOf is owner's usage result under caps: its seeded figures
// (zeros when it has none) against the caps' limits.
func topicUsageOf(owner string, caps testkit.TopicsCaps) core.TopicUsageResult {
	seed, _ := testkit.TopicUsageSeedOf(owner)
	return core.TopicUsageResult{
		TopicsUsed: seed.Usage.TopicsUsed, TopicsLimit: caps.MaxTopics,
		ValuesUsed: seed.Usage.ValuesUsed, ValuesLimit: caps.MaxValues,
		BytesUsed: seed.Usage.BytesUsed, BytesLimit: caps.MaxStorageBytes,
	}
}

func topicUsageReq() testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpUsage}
}

func topicOwnerReq(owner string) testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpUsage, Owner: testkit.TopicOwnerArg(owner)}
}

// topicTarget is one deployment a Topic matrix row runs against.
type topicTarget struct {
	// surfaces is how many surfaces answer: 2, or 1 for a one-shot CLI
	// only deployment.
	surfaces int
	caps     testkit.TopicsCaps
	caller   func(testkit.CallerRosterEntry) testkit.SurfaceCaller
	run      func(t *testing.T, ctx context.Context, req testkit.TopicRequest, c testkit.SurfaceCaller) map[string]testkit.TopicResult
	// names are the surfaces that answer, and on runs req on one of them.
	names []string
	on    func(t *testing.T, ctx context.Context, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicResult
}

// matrixTopicTarget is d as a target, with the default caps.
func matrixTopicTarget(d *testkit.MatrixDeployment) topicTarget {
	tg := topicTarget{surfaces: 2, caps: testkit.TopicsConfigDefaults(), caller: d.Caller}
	tg.names = []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}
	if d.Serve == nil {
		tg.surfaces = 1
		tg.names = tg.names[:1]
	}
	tg.on = func(t *testing.T, ctx context.Context, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicResult {
		t.Helper()
		return d.TopicOn(t, ctx, surface, req, c)
	}
	tg.run = func(t *testing.T, ctx context.Context, req testkit.TopicRequest, c testkit.SurfaceCaller) map[string]testkit.TopicResult {
		t.Helper()
		return d.Topic(t, ctx, req, c)
	}
	return tg
}

// openTopicTarget is an open-mode serve as a target.
func openTopicTarget(t *testing.T, srv *testkit.ServeHarness) topicTarget {
	t.Helper()
	admin := testkit.CallerEnv(callerVarName(t), srv.Secrets.AdminSecret.Reveal())
	wrong := testkit.CallerLiteral(testkit.NewWrongSecret(t, srv.Secrets.AdminSecret).Reveal())
	return topicTarget{
		surfaces: 2,
		names:    []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP},
		caps:     testkit.TopicsConfigDefaults(),
		on: func(t *testing.T, ctx context.Context, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicResult {
			t.Helper()
			run := testkit.RunCLITopic
			if surface == testkit.StatusSurfaceMCP {
				run = testkit.RunMCPTopic
			}
			res, err := run(ctx, srv, req, c)
			if err != nil {
				t.Fatalf("%s Topic %s: %v", surface, req.Op, err)
			}
			return res
		},
		caller: func(e testkit.CallerRosterEntry) testkit.SurfaceCaller {
			switch e.Declares {
			case testkit.RosterDeclaresNothing:
				return testkit.SurfaceCaller{}
			case testkit.RosterDeclaresAdmin:
				return admin
			case testkit.RosterDeclaresWrongSecret:
				return wrong
			}
			return testkit.CallerLiteral(e.Poster)
		},
		run: func(t *testing.T, ctx context.Context, req testkit.TopicRequest, c testkit.SurfaceCaller) map[string]testkit.TopicResult {
			t.Helper()
			res, err := testkit.RunTopic(ctx, srv, req, c)
			if err != nil {
				t.Fatalf("RunTopic: %v", err)
			}
			return res
		},
	}
}

// results runs req and checks the surfaces that answered are equivalent.
func (tg topicTarget) results(t *testing.T, ctx context.Context, req testkit.TopicRequest, c testkit.SurfaceCaller) map[string]testkit.TopicResult {
	t.Helper()
	res := tg.run(t, ctx, req, c)
	if len(res) != tg.surfaces {
		t.Fatalf("%d surface(s) answered; want %d", len(res), tg.surfaces)
	}
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("request %+v: %v", req, err)
	}
	return res
}

// refusal runs req and requires every surface to refuse with exactly want.
func (tg topicTarget) refusal(t *testing.T, ctx context.Context, req testkit.TopicRequest, c testkit.SurfaceCaller, want string) {
	t.Helper()
	for surface, r := range tg.results(t, ctx, req, c) {
		text, rejected, _, err := testkit.TopicCanonical(r)
		if err != nil || !rejected || text != want {
			t.Errorf("%s: text %q, rejected %v, err %v; want the refusal %q", surface, text, rejected, err, want)
		}
	}
}

// usage runs req and requires every surface to answer with exactly want.
func (tg topicTarget) usage(t *testing.T, ctx context.Context, req testkit.TopicRequest, c testkit.SurfaceCaller, want core.TopicUsageResult) {
	t.Helper()
	for surface, r := range tg.results(t, ctx, req, c) {
		if r.Rejected() || r.Usage == nil || *r.Usage != want {
			t.Errorf("%s: rejected %v (%q), usage %+v; want %+v", surface, r.Rejected(), r.ErrorText, r.Usage, want)
		}
	}
}

// checkTopicRosterEntry runs entry e's rows against tg in state.
func checkTopicRosterEntry(t *testing.T, tg topicTarget, e testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	ctx := t.Context()
	c := tg.caller(e)
	want := e.TopicExpectation(state)
	bot := testkit.TopicUsageBotOne.Owner
	switch want.Outcome {
	case testkit.TopicRefused:
		tg.refusal(t, ctx, topicUsageReq(), c, want.Refusal)
		// The identity tier precedes every other check: naming an owner
		// changes nothing, and the refusal echoes nothing.
		tg.refusal(t, ctx, topicOwnerReq(topicRuntimeValue(t, "")), c, want.Refusal)
		tg.refusal(t, ctx, topicOwnerReq(bot), c, want.Refusal)
		// The same for each read, whatever else the call holds.
		for _, req := range topicReadIdentityReqs(t, bot) {
			tg.refusal(t, ctx, req, c, want.Refusal)
		}
		for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			tg.refusal(t, ctx, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), c, want.Refusal)
		}
	case testkit.TopicOwner:
		own := topicUsageOf(want.Owner, tg.caps)
		tg.usage(t, ctx, topicUsageReq(), c, own)
		withIntent := topicUsageReq()
		withIntent.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
		tg.usage(t, ctx, withIntent, c, own)
		// Supplying `owner` is admin's alone, itself, another bot and the
		// empty string alike.
		for _, owner := range []string{want.Owner, testkit.TopicUsageBotTwo.Owner, ""} {
			tg.refusal(t, ctx, topicOwnerReq(owner), c, core.RefusalAdminCallerRequired)
		}
		// Owners is admin's alone, and so is `owner` on get and list.
		tg.refusal(t, ctx, testkit.TopicRequest{Op: testkit.TopicOpOwners}, c, core.RefusalAdminCallerRequired)
		for _, op := range []testkit.TopicOp{testkit.TopicOpOwners, testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpSearch} {
			for _, owner := range []string{want.Owner, testkit.TopicUsageBotTwo.Owner, ""} {
				for _, req := range topicIdentityFirsts(op) {
					req.Owner = testkit.TopicOwnerArg(owner)
					tg.refusal(t, ctx, req, c, core.RefusalAdminCallerRequired)
				}
			}
		}
	case testkit.TopicAdmin:
		tg.refusal(t, ctx, topicUsageReq(), c, core.TopicTextOwnerRequired)
		tg.refusal(t, ctx, topicOwnerReq(testkit.CallerMalformedPosterID), c, core.TopicTextOwnerMalformed)
		tg.usage(t, ctx, topicOwnerReq(testkit.CallerUnknownPosterID), c, topicUsageOf(testkit.CallerUnknownPosterID, tg.caps))
		for _, s := range testkit.TopicUsageSeeds {
			tg.usage(t, ctx, topicOwnerReq(s.Owner), c, topicUsageOf(s.Owner, tg.caps))
		}
		// Search is the same: the owner is wanted before the text is looked
		// at, a malformed one is refused, and a well-formed one is searched
		// (the seeded owners hold no index here, so a search that finds Topics is TestTopicIdentity_SearchRoster's).
		for _, req := range topicIdentityFirsts(testkit.TopicOpSearch) {
			tg.refusal(t, ctx, req, c, core.TopicTextOwnerRequired)
		}
		malformed := tsLexical(testkit.TopicSearchWordA)
		malformed.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
		tg.refusal(t, ctx, malformed, c, core.TopicTextOwnerMalformed)
		unknown := tsLexical(testkit.TopicSearchWordA)
		unknown.Owner = testkit.TopicOwnerArg(testkit.CallerUnknownPosterID)
		tsRequireHits(t, "unknown owner", tsSearch(t, ctx, tg, unknown, c), false, nil)
	}
}

// topicReadIdentityReqs are calls of get, list, owners and search that only an
// accepted caller could answer: bare, naming an owner and holding a cursor
// no caller could present, none of which any refusal may reach.
func topicReadIdentityReqs(t *testing.T, owner string) []testkit.TopicRequest {
	t.Helper()
	var out []testkit.TopicRequest
	for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch} {
		cursor := testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(topicRuntimeValue(t, ""))}
		out = append(out, cursor)
		for _, first := range topicIdentityFirsts(op) {
			named := first
			named.Owner = testkit.TopicOwnerArg(owner)
			out = append(out, first, named)
		}
	}
	return out
}

// topicIdentityFirsts are the first-page requests of op the identity rows
// make: bare, and for search also with a text, so a refusal of the identity
// tiers is seen to come before the text's.
func topicIdentityFirsts(op testkit.TopicOp) []testkit.TopicRequest {
	if op == testkit.TopicOpSearch {
		return []testkit.TopicRequest{pgFirst(op), tsLexical(testkit.TopicSearchWordA)}
	}
	return []testkit.TopicRequest{pgFirst(op)}
}

// runTopicRoster runs every roster entry of entries against tg in state,
// as parallel subtests named for the entry.
func runTopicRoster(t *testing.T, tg topicTarget, entries []testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	for _, e := range entries {
		t.Run(e.Name, func(t *testing.T) {
			t.Parallel()
			checkTopicRosterEntry(t, tg, e, state)
		})
	}
}

func topicFullRoster() []testkit.CallerRosterEntry {
	return append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
}

// topicStateRoster samples deployment-dependent classification. The full
// enforced roster covers every declaration, grant, deny and freshness category.
// Selected rows retain their original requests and tier assertions on both
// surfaces (CLI only for config errors). Disabled includes the unlisted human;
// missing visibility includes an otherwise-accepted unknown-bot-flag human.
// The complete accepted-search roster and visibility-variant tests remain.
func topicStateRoster(state testkit.TopicDeploymentState) []testkit.CallerRosterEntry {
	entries := []testkit.CallerRosterEntry{
		testkit.RosterAdmin, testkit.RosterNothingDeclared, testkit.RosterUnknownPoster,
		testkit.RosterBotFresh, testkit.RosterHumanAllowlisted,
	}
	switch state {
	case testkit.TopicStateDisabled:
		entries = append(entries, testkit.RosterBotStale)
		for _, e := range testkit.CallerRosterNotRecognized {
			if e.Poster == testkit.RosterHumanAllowlisted.Poster {
				entries = append(entries, e)
			}
		}
	case testkit.TopicStateVisibilityMissing:
		entries = append(entries, testkit.RosterMemberOfNothingGrant)
	}
	return entries
}

func TestTopicIdentity_EnforcedRoster(t *testing.T) {
	t.Parallel()
	for _, rg := range testkit.MatrixRosterGroups(topicFullRoster()) {
		t.Run(rg.Name, func(t *testing.T) {
			t.Parallel()
			d := testkit.StartVisibilityMatrix(t, rg.Options())
			seedTopicOwners(t, d.StateDir)
			runTopicRoster(t, matrixTopicTarget(d), rg.Entries, testkit.TopicStateEnforced)
		})
	}
}

// topicDisabledVisibility is one visibility.yaml in disabled mode listing
// every roster human caller.
func topicDisabledVisibility(roster []testkit.CallerRosterEntry) testkit.VisibilityFixture {
	spec := testkit.VisibilitySpec{Enforce: testkit.JSONLBool(false)}
	for _, e := range roster {
		if e.HumanCaller && !slices.Contains(spec.HumanCallers, e.Poster) {
			spec.HumanCallers = append(spec.HumanCallers, e.Poster)
		}
	}
	return testkit.VisibilityPresent("topic-disabled", spec)
}

func TestTopicIdentity_RosterOtherStates(t *testing.T) {
	t.Parallel()
	roster := topicStateRoster(testkit.TopicStateDisabled)

	// One visibility.yaml lists the human of every entry that is allowlisted;
	// the entry declaring the human without a listing runs on its own.
	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		var listed, unlisted []testkit.CallerRosterEntry
		for _, e := range roster {
			if e.Poster == testkit.JSONLPosterID(testkit.JSONLHuman) && !e.HumanCaller {
				unlisted = append(unlisted, e)
			} else {
				listed = append(listed, e)
			}
		}
		for _, part := range []struct {
			name    string
			entries []testkit.CallerRosterEntry
			vis     testkit.VisibilityFixture
		}{
			{"human callers listed", listed, topicDisabledVisibility(listed)},
			{"human not listed", unlisted, testkit.VisibilityDisabled()},
		} {
			t.Run(part.name, func(t *testing.T) {
				t.Parallel()
				d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{Visibility: &part.vis})
				seedTopicOwners(t, d.StateDir)
				runTopicRoster(t, matrixTopicTarget(d), part.entries, testkit.TopicStateDisabled)
			})
		}
	})
	t.Run("visibility config missing", func(t *testing.T) {
		t.Parallel()
		vis := testkit.VisibilityAbsent()
		d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{Visibility: &vis})
		seedTopicOwners(t, d.StateDir)
		runTopicRoster(t, matrixTopicTarget(d), topicStateRoster(testkit.TopicStateVisibilityMissing), testkit.TopicStateVisibilityMissing)
	})
	t.Run("open", func(t *testing.T) {
		t.Parallel()
		srv := startOpenTopicServe(t)
		runTopicRoster(t, openTopicTarget(t, srv), topicStateRoster(testkit.TopicStateOpen), testkit.TopicStateOpen)
	})
	t.Run("config error", func(t *testing.T) {
		t.Parallel()
		d := startConfigErrorTopicDeployment(t)
		runTopicRoster(t, matrixTopicTarget(d), topicStateRoster(testkit.TopicStateConfigError), testkit.TopicStateConfigError)
	})
}

// startOpenTopicServe serves an open-mode deployment (no connector
// instance) with a secrets file and the seeded owners.
func startOpenTopicServe(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	srv := startBareOpenTopicServe(t)
	seedTopicOwners(t, srv.StateDir)
	return srv
}

// startBareOpenTopicServe is startOpenTopicServe with no seeded owner, for
// the add rows: a usage-only seed writes owner records without indexes, and
// no owner it seeds may be written through add.
func startBareOpenTopicServe(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: h.StateDir, Secrets: &testkit.SecretsFixture{}})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return srv
}

// startConfigErrorTopicDeployment is a connector deployment whose
// connectors.yaml is invalid: serve is never started (it would refuse), so
// only the one-shot CLI answers.
func startConfigErrorTopicDeployment(t *testing.T) *testkit.MatrixDeployment {
	t.Helper()
	d := startBareConfigErrorTopicDeployment(t)
	seedTopicOwners(t, d.StateDir)
	return d
}

// startBareConfigErrorTopicDeployment is startConfigErrorTopicDeployment with
// no seeded owner (see startBareOpenTopicServe).
func startBareConfigErrorTopicDeployment(t *testing.T) *testkit.MatrixDeployment {
	t.Helper()
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true})
	d.SetConnectors(t, testkit.ConnectorsInvalidUnknownKey())
	return d
}

func TestTopicIdentity_RefusalBytesIdenticalAcrossCauses(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	owner := topicRuntimeValue(t, "")
	req := topicOwnerReq(owner)

	type sample struct {
		cause   string
		results map[string]testkit.TopicResult
		secret  string
	}
	var samples []sample
	collect := func(cause string, tg topicTarget, c testkit.SurfaceCaller, declared ...string) {
		samples = append(samples, sample{cause, tg.results(t, ctx, req, c), strings.Join(declared, "")})
	}

	enforced := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	seedTopicOwners(t, enforced.StateDir)
	etg := matrixTopicTarget(enforced)
	collect("nothing declared", etg, testkit.SurfaceCaller{})
	collect("unknown poster", etg, enforced.Caller(testkit.RosterUnknownPoster), testkit.CallerUnknownPosterID)
	collect("wrong secret", etg, enforced.WrongSecret(), enforced.WrongSecretValue().Reveal())

	open := openTopicTarget(t, startOpenTopicServe(t))
	collect("open mode, nothing declared", open, testkit.SurfaceCaller{})

	broken := matrixTopicTarget(startConfigErrorTopicDeployment(t))
	collect("config error, nothing declared", broken, testkit.SurfaceCaller{})

	for _, s := range samples {
		for surface, r := range s.results {
			if !r.Rejected() {
				t.Errorf("%s/%s: not refused", s.cause, surface)
			}
			if blob := string(r.Output) + r.ErrorText; strings.Contains(blob, owner) || (s.secret != "" && strings.Contains(blob, s.secret)) {
				t.Errorf("%s/%s echoes the owner or the declaration: %q", s.cause, surface, blob)
			}
		}
		base := samples[0]
		for surface, r := range s.results {
			want, ok := base.results[surface]
			if !ok {
				continue // the config-error deployment has no MCP surface
			}
			if r.ErrorText != want.ErrorText || string(r.Output) != string(want.Output) || r.ExitCode != want.ExitCode || r.IsError != want.IsError {
				t.Errorf("%s/%s differs from %s: %+v vs %+v", s.cause, surface, base.cause, r, want)
			}
		}
	}
	// The one text, on each surface.
	for _, r := range samples[0].results {
		if text, _, _, _ := testkit.TopicCanonical(r); text != core.RefusalAcceptedCallerIdentityRequired {
			t.Errorf("refusal text %q; want %q", text, core.RefusalAcceptedCallerIdentityRequired)
		}
	}
}

// topicVisibilityVariants vary every visibility.yaml setting but
// human_callers, which every variant fixes to the accepted human.
func topicVisibilityVariants() []testkit.VisibilityFixture {
	human := []string{testkit.JSONLPosterID(testkit.JSONLHuman)}
	variants := []struct {
		name string
		spec testkit.VisibilitySpec
	}{
		{"baseline", testkit.VisibilitySpec{Enforce: testkit.JSONLBool(true)}},
		{"grant", testkit.VisibilitySpec{Grants: []testkit.VisibilityEntry{testkit.VisibilityGrant(testkit.JSONLBotTwo, testkit.JSONLChannelOne)}}},
		{"deny", testkit.VisibilitySpec{Denies: []testkit.VisibilityEntry{testkit.VisibilityGrant(testkit.JSONLBotOne, testkit.JSONLDM)}}},
		{"membership_max_age", testkit.VisibilitySpec{MembershipMaxAge: testkit.RosterStaleAfter.String()}},
		{"enforce off", testkit.VisibilitySpec{Enforce: testkit.JSONLBool(false)}},
	}
	out := make([]testkit.VisibilityFixture, 0, len(variants))
	for _, v := range variants {
		v.spec.HumanCallers = human
		out = append(out, testkit.VisibilityPresent("topic-ii3-"+v.name, v.spec))
	}
	return out
}

// TestTopicIdentity_OutcomeIgnoresVisibilityConfig runs one deployment
// through every visibility variant (a restart each) and requires every
// caller's outcome on both surfaces to equal the baseline's. Membership
// freshness is the roster's stale entries' (TestTopicIdentity_EnforcedRoster).
func TestTopicIdentity_OutcomeIgnoresVisibilityConfig(t *testing.T) {
	t.Parallel()
	variants := topicVisibilityVariants()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{Visibility: &variants[0], NoStart: true})
	callers := []testkit.CallerRosterEntry{
		testkit.RosterAdmin, testkit.RosterNothingDeclared, testkit.RosterUnknownPoster,
		testkit.RosterBotFresh, testkit.RosterGrantStale, testkit.RosterHumanAllowlisted,
	}
	var baseline map[string]string
	for i, v := range variants {
		if i > 0 {
			d.Stop(t)
		}
		d.SetVisibility(t, v)
		if i == 0 {
			// Through core, so a search has an index to read.
			d.SeedTopics(t, testkit.TopicsConfigDefaults(), topicSearchRosterOwners(callers, testkit.TopicStateEnforced)...)
		}
		if d.Serve == nil {
			d.Start(t)
		}
		got := map[string]string{}
		// One sequential subtest per caller, each call with its own bound
		// (never one shared across the variant's calls, which grow with every
		// variant and caller). The subtests are not parallel: each variant's
		// restart must follow the last caller's answers, and a parallel group
		// would queue every caller behind the package's parallel slots.
		for _, e := range callers {
			t.Run(v.Name+"/"+e.Name, func(t *testing.T) {
				ctx := t.Context()
				for _, req := range topicVisibilityReqs() {
					res := d.Topic(t, ctx, req, d.Caller(e))
					if err := testkit.CheckTopicEquivalence(res); err != nil {
						t.Errorf("%s, %s: %v", v.Name, e.Name, err)
					}
					text, rejected, _, err := testkit.TopicCanonical(res[testkit.StatusSurfaceMCP])
					if err != nil {
						t.Fatalf("%s, %s: %v", v.Name, e.Name, err)
					}
					outcome := "ok"
					if rejected {
						outcome = "refused"
					}
					got[e.Name+"/"+topicVisibilityKey(req)] = text + "|" + outcome
				}
			})
		}
		if baseline == nil {
			baseline = got
			continue
		}
		for k, want := range baseline {
			if got[k] != want {
				t.Errorf("variant %s, %s: %q; baseline %q", v.Name, k, got[k], want)
			}
		}
	}
	// The baseline itself is the roster's expectation: refused callers are
	// refused whatever they name, an owner reads and fails to name one, and
	// admin fails to name none and reads the owner it names, for usage and
	// for search alike.
	for _, op := range []testkit.TopicOp{testkit.TopicOpUsage, testkit.TopicOpSearch} {
		bare, naming := topicVisibilityKey(topicVisibilityReq(op, false)), topicVisibilityKey(topicVisibilityReq(op, true))
		for _, e := range callers {
			noOwner, named := baseline[e.Name+"/"+bare], baseline[e.Name+"/"+naming]
			switch e.TopicExpectation(testkit.TopicStateEnforced).Outcome {
			case testkit.TopicRefused:
				if !strings.HasSuffix(noOwner, "|refused") || !strings.HasSuffix(named, "|refused") {
					t.Errorf("%s %s: baseline %q / %q; want both refused", op, e.Name, noOwner, named)
				}
			case testkit.TopicOwner:
				if !strings.HasSuffix(noOwner, "|ok") || !strings.HasSuffix(named, "|refused") {
					t.Errorf("%s %s: baseline %q / %q; want it to read, and be refused naming an owner", op, e.Name, noOwner, named)
				}
			case testkit.TopicAdmin:
				if !strings.HasSuffix(noOwner, "|refused") || !strings.HasSuffix(named, "|ok") {
					t.Errorf("%s %s: baseline %q / %q; want it refused naming none, and to read naming one", op, e.Name, noOwner, named)
				}
			}
		}
	}
}

// topicVisibilityReq is op's request of the II-3 rows, naming an owner or not.
func topicVisibilityReq(op testkit.TopicOp, naming bool) testkit.TopicRequest {
	req := topicUsageReq()
	if op == testkit.TopicOpSearch {
		req = tsLexical(testkit.TopicSearchWordA)
	}
	if naming {
		req.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
	}
	return req
}

// topicVisibilityReqs are the II-3 rows' requests: usage and search, each
// bare and naming an owner.
func topicVisibilityReqs() []testkit.TopicRequest {
	var out []testkit.TopicRequest
	for _, op := range []testkit.TopicOp{testkit.TopicOpUsage, testkit.TopicOpSearch} {
		out = append(out, topicVisibilityReq(op, false), topicVisibilityReq(op, true))
	}
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for _, named := range []bool{false, true} {
			r := topicVisibilityReq(testkit.TopicOpSearch, named)
			r.Mode = testkit.TopicModeArg(mode)
			out = append(out, r)
		}
	}
	return out
}

// topicVisibilityKey names req's row of the II-3 baseline: its operation and
// whether it names an owner.
func topicVisibilityKey(req testkit.TopicRequest) string {
	mode := ""
	if req.Mode != nil {
		mode = "/" + *req.Mode
	}
	return string(req.Op) + mode + "/" + topicOwnerKey(req)
}

func topicOwnerKey(req testkit.TopicRequest) string {
	if req.Owner == nil {
		return "-"
	}
	return "owner"
}

func TestTopicIdentity_AdminSecretAsOwnerAndRotation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	seedTopicOwners(t, d.StateDir)

	// The admin secret as `owner` over MCP (never on argv) and a wrong
	// strong secret as `owner` on the CLI are one malformed owner, whose
	// text names neither.
	adminSecret := d.Secrets.AdminSecret.Reveal()
	mcpRes, err := testkit.RunMCPTopic(ctx, d.Serve, topicOwnerReq(adminSecret), d.Admin())
	if err != nil {
		t.Fatalf("RunMCPTopic: %v", err)
	}
	cliRes, err := testkit.RunCLITopic(ctx, d.CLI, topicOwnerReq(d.WrongSecretValue().Reveal()), d.Admin())
	if err != nil {
		t.Fatalf("RunCLITopic: %v", err)
	}
	for _, r := range []testkit.TopicResult{mcpRes, cliRes} {
		text, rejected, _, err := testkit.TopicCanonical(r)
		if err != nil || !rejected || text != core.TopicTextOwnerMalformed {
			t.Errorf("%s: %q, rejected %v, err %v; want %q", r.Surface, text, rejected, err, core.TopicTextOwnerMalformed)
		}
		if strings.Contains(r.ErrorText, adminSecret) || strings.Contains(r.ErrorText, d.WrongSecretValue().Reveal()) {
			t.Errorf("%s: the refusal echoes a secret", r.Surface)
		}
	}

	// Rotate the secrets file under the running serve.
	rotated := testkit.NewAdminSecret(t)
	testkit.WriteSecretsFile(t, testkit.SecretsFixture{ConfigHome: d.Secrets.ConfigHome, AdminSecret: rotated})
	oldAdmin := d.Admin()
	newAdmin := testkit.CallerEnv(callerVarName(t), rotated.Reveal())
	check := func(surface string, c testkit.SurfaceCaller, want string) {
		t.Helper()
		r := d.TopicOn(t, ctx, surface, topicUsageReq(), c)
		if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != want {
			t.Errorf("%s: %q, rejected %v, err %v; want %q", surface, text, rejected, err, want)
		}
	}
	// MCP: serve's start-time secret still answers; the new one is refused.
	check(testkit.StatusSurfaceMCP, oldAdmin, core.TopicTextOwnerRequired)
	check(testkit.StatusSurfaceMCP, newAdmin, core.RefusalAcceptedCallerIdentityRequired)
	// CLI: the file's current secret answers; the old one is refused.
	check(testkit.StatusSurfaceCLI, newAdmin, core.TopicTextOwnerRequired)
	check(testkit.StatusSurfaceCLI, oldAdmin, core.RefusalAcceptedCallerIdentityRequired)
}

// ---------------------------------------------------------------------
// Add rows
// ---------------------------------------------------------------------
//
// An add changes state, so the second surface of one request would find the
// first's Topic: addEach gives every surface a Topic key of its own (the add
// result echoes no key, so the two results are still byte-comparable) and
// then compares the owner's usage before and after against the figures the
// calls must add. Add rows run in deployments that never seed usage figures
// (a usage-only seed writes an owner record without its indexes, and no
// owner it seeds may be written through add) and run their entries one at a
// time, so each entry's before and after reads are its own.
//
//   - TestTopicIdentity_AddRoster and TestTopicIdentity_AddRosterOtherStates:
//     the full enforced roster and representative caller classes in the other
//     served states, on both surfaces (see topicStateRoster).
//     A refused entry gets exactly the one caller-identity refusal whatever
//     it names, and nothing is written for any owner it could have named; an
//     accepted bot adds to its own Topics and to nobody else's, and is
//     refused "admin caller required" when it supplies `owner` (bot B's figures unchanged, its own too); admin without `owner` gets
//     "owner required", and with a well-formed owner adds under it.
//     The same entries also run the remove and delete rows below
//     (checkTopicRemoveDeleteRosterEntry, called last by
//     checkTopicAddRosterEntry), so these tests cover all three writes.
//   - TestTopicIdentity_AddIgnoresVisibilityConfig.
//   - TestTopicIdentity_AddSharedAndSeparateSets.

// topicAddKey is a fresh valid key for one add.
func topicAddKey(t testing.TB) string {
	t.Helper()
	return testkit.TopicKeyPlaceholder + " " + topicRuntimeValue(t, "")
}

func topicAddReq(key string, values ...string) testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(key), Values: values}
}

func topicAddOwnerReq(key, owner string, values ...string) testkit.TopicRequest {
	req := topicAddReq(key, values...)
	req.Owner = testkit.TopicOwnerArg(owner)
	return req
}

// topicAddValues are the two distinct values the roster rows add.
func topicAddValues() []string {
	return []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}
}

// topicFreshOwner is a well-formed owner no other row names.
func topicFreshOwner(t testing.TB) string {
	t.Helper()
	return testkit.JSONLPosterID(topicRuntimeValue(t, "U0"))
}

// addEach runs an add of values with a key of its own on every surface of tg
// for c (naming owner when it is not nil), requires the surfaces equivalent
// and returns the results with the bytes of the keys it used.
func (tg topicTarget) addEach(t *testing.T, ctx context.Context, c testkit.SurfaceCaller, owner *string, values []string) (map[string]testkit.TopicResult, int64) {
	t.Helper()
	res := map[string]testkit.TopicResult{}
	var keyBytes int64
	for _, name := range tg.names {
		req := topicAddReq(topicAddKey(t), values...)
		req.Owner = owner
		keyBytes += int64(len(*req.Key))
		res[name] = tg.on(t, ctx, name, req, c)
	}
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("add: %v", err)
	}
	return res, keyBytes
}

// requireStoredValues fails t unless every result is an accepted add with
// stored at every supplied position.
func requireStoredValues(t *testing.T, res map[string]testkit.TopicResult, values []string) {
	t.Helper()
	for surface, r := range res {
		if r.Rejected() || r.Add == nil || !slices.Equal(r.Add.Outcomes, testkit.TopicStoredOutcomes(len(values))) {
			t.Errorf("%s: rejected %v (%q), add %+v; want %d stored outcomes", surface, r.Rejected(), r.ErrorText, r.Add, len(values))
		}
	}
}

// usageOf observes mutation side effects through the served MCP surface when
// present, or CLI in config-error deployments. The operation under test still
// runs on both surfaces; usage parity belongs to the read roster. Avoiding a
// fresh CLI/store open for every observer keeps the full enforced write roster
// practical without dropping any owner-before/after comparison.
func (tg topicTarget) usageOf(t *testing.T, ctx context.Context, owner string) *core.TopicUsageResult {
	t.Helper()
	r := tg.on(t, ctx, tg.names[len(tg.names)-1], topicOwnerReq(owner), tg.caller(testkit.RosterAdmin))
	if r.Rejected() {
		return nil
	}
	return r.Usage
}

// topicDistinctOwners removes repeated observer/target requests while keeping
// the first occurrence's order, including an explicitly empty owner.
func topicDistinctOwners(owners ...string) []string {
	var out []string
	for _, owner := range owners {
		if !slices.Contains(out, owner) {
			out = append(out, owner)
		}
	}
	return out
}

// snapshot reads the usage of every distinct owner.
func (tg topicTarget) snapshot(t *testing.T, ctx context.Context, owners ...string) map[string]*core.TopicUsageResult {
	t.Helper()
	out := map[string]*core.TopicUsageResult{}
	for _, o := range topicDistinctOwners(owners...) {
		out[o] = tg.usageOf(t, ctx, o)
	}
	return out
}

func sameUsage(a, b *core.TopicUsageResult) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// requireUnchanged fails t for every owner whose usage differs from before.
func (tg topicTarget) requireUnchanged(t *testing.T, ctx context.Context, what string, before map[string]*core.TopicUsageResult) {
	t.Helper()
	for o, was := range before {
		if now := tg.usageOf(t, ctx, o); !sameUsage(was, now) {
			t.Errorf("%s changed an owner's usage: %+v before, %+v after", what, was, now)
		}
	}
}

// requireAdded fails t unless owner's usage grew by exactly what addEach's
// calls stored: one Topic and every value per surface, and the bytes of the
// keys and the values.
func (tg topicTarget) requireAdded(t *testing.T, ctx context.Context, owner string, before *core.TopicUsageResult, keyBytes int64, values []string) {
	t.Helper()
	n := int64(len(tg.names))
	var valueBytes int64
	for _, v := range values {
		valueBytes += int64(len(v))
	}
	after := tg.usageOf(t, ctx, owner)
	if before == nil || after == nil {
		t.Errorf("usage of the target is unreadable: before %+v, after %+v", before, after)
		return
	}
	want := *before
	want.TopicsUsed += n
	want.ValuesUsed += n * int64(len(values))
	want.BytesUsed += keyBytes + n*valueBytes
	if *after != want {
		t.Errorf("usage after the adds %+v; want %+v", *after, want)
	}
}

// checkTopicAddRosterEntry runs entry e's add rows against tg in state.
func checkTopicAddRosterEntry(t *testing.T, tg topicTarget, e testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	ctx := t.Context()
	c := tg.caller(e)
	want := e.TopicExpectation(state)
	botA, botB := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
	probe := topicFreshOwner(t)
	values := topicAddValues()
	switch want.Outcome {
	case testkit.TopicRefused:
		owners := []string{probe, botA, botB}
		if e.Declares == testkit.RosterDeclaresPoster {
			owners = append(owners, e.Poster)
		}
		before := tg.snapshot(t, ctx, owners...)
		// The identity tier precedes every other check, a value that would
		// fail validation included, and naming an owner changes nothing.
		for _, req := range []testkit.TopicRequest{
			topicAddReq(topicAddKey(t), values...),
			topicAddOwnerReq(topicAddKey(t), probe, values...),
			topicAddOwnerReq(topicAddKey(t), botA, values...),
			topicAddReq(topicAddKey(t), ""),
		} {
			tg.refusal(t, ctx, req, c, want.Refusal)
		}
		tg.requireUnchanged(t, ctx, "a refused add", before)
	case testkit.TopicOwner:
		own := want.Owner
		before := tg.snapshot(t, ctx, own, botA, botB, probe)
		res, keyBytes := tg.addEach(t, ctx, c, nil, values)
		requireStoredValues(t, res, values)
		tg.requireAdded(t, ctx, own, before[own], keyBytes, values)
		for _, o := range []string{botA, botB, probe} {
			if o != own && !sameUsage(before[o], tg.usageOf(t, ctx, o)) {
				t.Errorf("an add by %s changed another owner's usage", e.Name)
			}
		}
		// Supplying `owner` is admin's alone: itself, another bot and the
		// empty string alike, and nothing is written for any of them.
		after := tg.snapshot(t, ctx, own, botA, botB, probe)
		for _, owner := range topicDistinctOwners(own, botB, "") {
			tg.refusal(t, ctx, topicAddOwnerReq(topicAddKey(t), owner, values...), c, core.RefusalAdminCallerRequired)
		}
		tg.requireUnchanged(t, ctx, "an add naming an owner", after)
	case testkit.TopicAdmin:
		before := tg.snapshot(t, ctx, botA, botB, probe)
		tg.refusal(t, ctx, topicAddReq(topicAddKey(t), values...), c, core.TopicTextOwnerRequired)
		tg.refusal(t, ctx, topicAddOwnerReq(topicAddKey(t), testkit.CallerMalformedPosterID, values...), c, core.TopicTextOwnerMalformed)
		tg.requireUnchanged(t, ctx, "an admin add that names no valid owner", before)
		res, keyBytes := tg.addEach(t, ctx, c, testkit.TopicOwnerArg(probe), values)
		requireStoredValues(t, res, values)
		tg.requireAdded(t, ctx, probe, before[probe], keyBytes, values)
		for _, o := range []string{botA, botB} {
			if !sameUsage(before[o], tg.usageOf(t, ctx, o)) {
				t.Errorf("an admin add to another owner changed an owner's usage")
			}
		}
	}
	checkTopicRemoveDeleteRosterEntry(t, tg, e, state)
	checkTopicAliasRosterEntry(t, tg, e, state)
	checkTopicMergeRosterEntry(t, tg, e, state)
}

// runTopicAddRoster runs every entry against tg in state, one at a time.
func runTopicAddRoster(t *testing.T, tg topicTarget, entries []testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	for _, e := range entries {
		t.Run(e.Name, func(t *testing.T) { checkTopicAddRosterEntry(t, tg, e, state) })
	}
}

func TestTopicIdentity_AddRoster(t *testing.T) {
	t.Parallel()
	for _, rg := range testkit.MatrixRosterGroups(topicFullRoster()) {
		t.Run(rg.Name, func(t *testing.T) {
			t.Parallel()
			d := testkit.StartVisibilityMatrix(t, rg.Options())
			runTopicAddRoster(t, matrixTopicTarget(d), rg.Entries, testkit.TopicStateEnforced)
		})
	}
}

func TestTopicIdentity_AddRosterOtherStates(t *testing.T) {
	t.Parallel()
	roster := topicStateRoster(testkit.TopicStateDisabled)
	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		var listed, unlisted []testkit.CallerRosterEntry
		for _, e := range roster {
			if e.Poster == testkit.JSONLPosterID(testkit.JSONLHuman) && !e.HumanCaller {
				unlisted = append(unlisted, e)
			} else {
				listed = append(listed, e)
			}
		}
		for _, part := range []struct {
			name    string
			entries []testkit.CallerRosterEntry
			vis     testkit.VisibilityFixture
		}{
			{"human callers listed", listed, topicDisabledVisibility(listed)},
			{"human not listed", unlisted, testkit.VisibilityDisabled()},
		} {
			t.Run(part.name, func(t *testing.T) {
				t.Parallel()
				d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{Visibility: &part.vis})
				runTopicAddRoster(t, matrixTopicTarget(d), part.entries, testkit.TopicStateDisabled)
			})
		}
	})
	t.Run("visibility config missing", func(t *testing.T) {
		t.Parallel()
		vis := testkit.VisibilityAbsent()
		d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{Visibility: &vis})
		runTopicAddRoster(t, matrixTopicTarget(d), topicStateRoster(testkit.TopicStateVisibilityMissing), testkit.TopicStateVisibilityMissing)
	})
	t.Run("open", func(t *testing.T) {
		t.Parallel()
		runTopicAddRoster(t, openTopicTarget(t, startBareOpenTopicServe(t)), topicStateRoster(testkit.TopicStateOpen), testkit.TopicStateOpen)
	})
	t.Run("config error", func(t *testing.T) {
		t.Parallel()
		runTopicAddRoster(t, matrixTopicTarget(startBareConfigErrorTopicDeployment(t)), topicStateRoster(testkit.TopicStateConfigError), testkit.TopicStateConfigError)
	})
}

// TestTopicIdentity_AddIgnoresVisibilityConfig runs one deployment
// through every visibility variant (a restart each) and requires every
// caller's add, alias add and alias remove (of one alias), remove (of one
// value) and delete, without `owner` and naming bot B, to give on both
// surfaces the result or refusal it gave under the baseline (for every write).
func TestTopicIdentity_AddIgnoresVisibilityConfig(t *testing.T) {
	t.Parallel()
	variants := topicVisibilityVariants()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{Visibility: &variants[0], NoStart: true})
	callers := []testkit.CallerRosterEntry{
		testkit.RosterAdmin, testkit.RosterNothingDeclared, testkit.RosterUnknownPoster,
		testkit.RosterBotFresh, testkit.RosterGrantStale, testkit.RosterHumanAllowlisted,
	}
	named := testkit.TopicUsageBotTwo.Owner
	values := topicAddValues()
	var baseline map[string]string
	for i, v := range variants {
		if i > 0 {
			d.Stop(t)
		}
		d.SetVisibility(t, v)
		if d.Serve == nil {
			d.Start(t)
		}
		got := map[string]string{}
		var mu sync.Mutex
		// A variant's callers run in parallel subtests; the variant's subtest
		// returns once they all have, so the next restart finds none running.
		t.Run(v.Name, func(t *testing.T) {
			for _, e := range callers {
				t.Run(e.Name, func(t *testing.T) {
					t.Parallel()
					ctx := t.Context()
					for _, owner := range []*string{nil, testkit.TopicOwnerArg(named)} {
						// One add, one remove of a value and one delete per
						// surface, each on a key of that surface's own (no
						// result echoes a key), in this order so an accepted
						// caller's remove and delete find the Topic its add
						// made.
						keys, aliases := map[string]string{}, map[string]string{}
						for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
							keys[surface], aliases[surface] = topicAddKey(t), topicAddKey(t)
						}
						ops := []struct {
							label string
							mk    func(surface string) testkit.TopicRequest
						}{
							{"add", func(s string) testkit.TopicRequest { return topicAddReq(keys[s], values...) }},
							{"alias-add", func(s string) testkit.TopicRequest {
								return testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[s], aliases[s])
							}},
							{"alias-remove", func(s string) testkit.TopicRequest {
								return testkit.TopicAliasReq(testkit.TopicOpAliasRemove, keys[s], aliases[s])
							}},
							{"merge", func(s string) testkit.TopicRequest { return testkit.TopicMergeReq(keys[s], keys[s]) }},
							{"remove", func(s string) testkit.TopicRequest { return topicRemoveReq(keys[s], values[0]) }},
							{"delete", func(s string) testkit.TopicRequest { return topicDeleteReq(keys[s]) }},
						}
						for _, op := range ops {
							res := map[string]testkit.TopicResult{}
							for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
								res[surface] = d.TopicOn(t, ctx, surface, topicNaming(op.mk(surface), owner), d.Caller(e))
							}
							if err := testkit.CheckTopicEquivalence(res); err != nil {
								t.Errorf("%s, %s, %s: %v", v.Name, e.Name, op.label, err)
							}
							text, rejected, _, err := testkit.TopicCanonical(res[testkit.StatusSurfaceMCP])
							if err != nil {
								t.Fatalf("%s, %s, %s: %v", v.Name, e.Name, op.label, err)
							}
							outcome := "ok"
							if rejected {
								outcome = "refused"
							}
							mu.Lock()
							got[e.Name+"/"+topicAddOwnerLabel(owner)+"/"+op.label] = text + "|" + outcome
							mu.Unlock()
						}
					}
				})
			}
		})
		if baseline == nil {
			baseline = got
			continue
		}
		for k, want := range baseline {
			if got[k] != want {
				t.Errorf("variant %s, %s: %q; baseline %q", v.Name, k, got[k], want)
			}
		}
	}
	for _, e := range callers {
		for _, op := range []string{"add", "alias-add", "alias-remove", "remove", "delete"} {
			own, withOwner := baseline[e.Name+"/-/"+op], baseline[e.Name+"/owner/"+op]
			switch e.TopicExpectation(testkit.TopicStateEnforced).Outcome {
			case testkit.TopicRefused:
				if !strings.HasSuffix(own, "|refused") || !strings.HasSuffix(withOwner, "|refused") {
					t.Errorf("%s %s: baseline %q / %q; want both refused", e.Name, op, own, withOwner)
				}
			case testkit.TopicOwner:
				if !strings.HasSuffix(own, "|ok") || !strings.HasSuffix(withOwner, "|refused") {
					t.Errorf("%s %s: baseline %q / %q; want it to run, and be refused naming an owner", e.Name, op, own, withOwner)
				}
			case testkit.TopicAdmin:
				if !strings.HasSuffix(own, "|refused") || !strings.HasSuffix(withOwner, "|ok") {
					t.Errorf("%s %s: baseline %q / %q; want it refused naming none, and to run naming one", e.Name, op, own, withOwner)
				}
			}
		}
	}
}

// topicAddOwnerLabel is "owner" when an add names an owner, "-" when not.
func topicAddOwnerLabel(owner *string) string {
	return topicOwnerKey(testkit.TopicRequest{Owner: owner})
}

// topicUsageAfter is the usage of an owner holding exactly the given Topics,
// each a key and its values, under caps.
func topicUsageAfter(caps testkit.TopicsCaps, topics ...[]string) core.TopicUsageResult {
	u := core.TopicUsageResult{TopicsLimit: caps.MaxTopics, ValuesLimit: caps.MaxValues, BytesLimit: caps.MaxStorageBytes}
	for _, topic := range topics {
		u.TopicsUsed++
		for i, s := range topic {
			if i > 0 {
				u.ValuesUsed++
			}
			u.BytesUsed += int64(len(s))
		}
	}
	return u
}

// requireAddOutcome runs req on surface for c and requires the add result.
func requireAddOutcome(t *testing.T, ctx context.Context, tg topicTarget, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller, outcomes []string) {
	t.Helper()
	r := tg.on(t, ctx, surface, req, c)
	if r.Rejected() || r.Add == nil || !slices.Equal(r.Add.Outcomes, outcomes) {
		t.Errorf("%s: rejected %v (%q), add %+v; want outcomes %v", surface, r.Rejected(), r.ErrorText, r.Add, outcomes)
	}
}

// TestTopicIdentity_AddOneIdentityOneSet (first half): a CLI process and
// an MCP session declaring one bot share its Topics and its usage; the second
// call finds the first's Topic, and another bot has none.
func TestTopicIdentity_AddOneIdentityOneSet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	tg := matrixTopicTarget(d)
	botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
	botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
	key := topicAddKey(t)
	first, second, third := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird

	requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceCLI, topicAddReq(key, first, second), botA, testkit.TopicStoredOutcomes(2))
	requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceMCP, topicAddReq(key, second, third), botA, []string{core.TopicOutcomeStored, core.TopicOutcomeStored})
	tg.usage(t, ctx, topicUsageReq(), botA, topicUsageAfter(tg.caps, []string{key, first, second, third}))
	tg.usage(t, ctx, topicUsageReq(), botB, topicUsageAfter(tg.caps))
}

// TestTopicIdentity_AddOneBotTwoInstances (second half): one bot's
// native ID under two instances is two identities with two separate sets.
// Only the JSONL instance is configured, so admin names both.
func TestTopicIdentity_AddOneBotTwoInstances(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	tg := matrixTopicTarget(d)
	admin := d.Admin()
	botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
	key := topicAddKey(t)
	first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
	instances := []struct{ owner, value string }{
		{testkit.TopicUsageBotOne.Owner, first},
		{testkit.CallerUnconfiguredInstancePosterID, second},
	}
	for i, in := range instances {
		surface := tg.names[i%len(tg.names)]
		requireAddOutcome(t, ctx, tg, surface, topicAddOwnerReq(key, in.owner, in.value), admin, testkit.TopicStoredOutcomes(1))
	}
	for _, in := range instances {
		tg.usage(t, ctx, topicOwnerReq(in.owner), admin, topicUsageAfter(tg.caps, []string{key, in.value}))
	}
	// The configured instance's identity is the bot's own set, as it reads it.
	tg.usage(t, ctx, topicUsageReq(), botA, topicUsageAfter(tg.caps, []string{key, first}))
}

// TestTopicIdentity_AddSameKeyTwoBots: two bots each create a
// Topic of the same key with different values; each gets stored at every position and
// each usage shows only its own.
func TestTopicIdentity_AddSameKeyTwoBots(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	tg := matrixTopicTarget(d)
	botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
	botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
	key := testkit.TopicKeyPlaceholder
	first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond

	requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceCLI, topicAddReq(key, first), botA, testkit.TopicStoredOutcomes(1))
	requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceMCP, topicAddReq(key, second), botB, testkit.TopicStoredOutcomes(1))
	tg.usage(t, ctx, topicUsageReq(), botA, topicUsageAfter(tg.caps, []string{key, first}))
	tg.usage(t, ctx, topicUsageReq(), botB, topicUsageAfter(tg.caps, []string{key, second}))
}

// topicSearchRosterOwners are the owners a search roster deployment holds the
// search world for: each accepted entry's own poster, and the bot an admin
// entry names.
func topicSearchRosterOwners(entries []testkit.CallerRosterEntry, state testkit.TopicDeploymentState) []testkit.TopicOwnerSeed {
	owners := []string{testkit.TopicUsageBotOne.Owner}
	for _, e := range entries {
		if want := e.TopicExpectation(state); want.Outcome == testkit.TopicOwner && !slices.Contains(owners, want.Owner) {
			owners = append(owners, want.Owner)
		}
	}
	out := make([]testkit.TopicOwnerSeed, len(owners))
	for i, owner := range owners {
		out[i] = testkit.TopicOwnerSeed{Owner: owner, Seeds: testkit.TopicSearchSeeds()}
	}
	return out
}

// topicSearchRosterAccepted is the entries state lets past the identity tier.
func topicSearchRosterAccepted(entries []testkit.CallerRosterEntry, state testkit.TopicDeploymentState) []testkit.CallerRosterEntry {
	return slices.DeleteFunc(slices.Clone(entries), func(e testkit.CallerRosterEntry) bool {
		return e.TopicExpectation(state).Outcome == testkit.TopicRefused
	})
}

// startTopicSearchRoster starts the deployment opts describes with the search
// world seeded, through core, for every owner the entries search as: the
// usage-only seeds of the other roster rows hold no index to search.
func startTopicSearchRoster(t *testing.T, start func(testing.TB, testkit.MatrixOptions) *testkit.MatrixDeployment, opts testkit.MatrixOptions, entries []testkit.CallerRosterEntry, state testkit.TopicDeploymentState) *testkit.MatrixDeployment {
	t.Helper()
	opts.NoStart = true
	d := start(t, opts)
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), topicSearchRosterOwners(entries, state)...)
	d.Start(t)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	return d
}

// checkTopicSearchRosterEntry runs the search rows of an accepted entry e
// against tg in state: an accepted bot finds its own Topics'
// values, an `intent` changing nothing, and admin, wanting an owner, finds
// the one it names and an owner with no Topics reads as empty.
func checkTopicSearchRosterEntry(t *testing.T, tg topicTarget, e testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	ctx := t.Context()
	c := tg.caller(e)
	all := testkit.TopicSearchCases[1]
	req := tsLexical(all.Text)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		r := tsInMode(all.Text, testkit.TopicModeArg(mode))
		switch e.TopicExpectation(state).Outcome {
		case testkit.TopicAdmin:
			tg.refusal(t, ctx, r, c, core.TopicTextOwnerRequired)
			r.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
		case testkit.TopicOwner:
		default:
			t.Fatal("search roster contains a refused caller")
		}
		r.K = testkit.TopicKArg(core.MaxK)
		p := tsSearch(t, ctx, tg, r, c)
		var wantHits []testkit.TopicSearchHit
		if mode == core.TopicSearchModeHybrid {
			wantHits = all.Want
		}
		if tg.surfaces > 1 {
			wantHits = testkit.TopicSearchAllHits()
		}
		tsRequireHits(t, mode+"/"+e.Name, p, false, wantHits)
		pending := int64(0)
		for _, seed := range testkit.TopicSearchSeeds() {
			pending += int64(len(seed.Values))
		}
		if tg.surfaces > 1 {
			pending = 0
		}
		if p.Search.NotYetSearchable == nil || *p.Search.NotYetSearchable != pending {
			t.Fatalf("%s lost own pending count", mode)
		}
	}
	switch e.TopicExpectation(state).Outcome {
	case testkit.TopicOwner:
		plain := tsSearch(t, ctx, tg, req, c)
		tsRequireHits(t, e.Name, plain, false, all.Want)
		req.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
		if withIntent := tsSearch(t, ctx, tg, req, c); string(withIntent.Output) != string(plain.Output) {
			t.Errorf("search with an intent: output %q; want the page without one, %q", withIntent.Output, plain.Output)
		}
	case testkit.TopicAdmin:
		tg.refusal(t, ctx, req, c, core.TopicTextOwnerRequired)
		named := req
		named.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
		tsRequireHits(t, "admin naming a bot", tsSearch(t, ctx, tg, named, c), false, all.Want)
		named.Owner = testkit.TopicOwnerArg(testkit.CallerUnknownPosterID)
		tsRequireHits(t, "admin naming an owner without Topics", tsSearch(t, ctx, tg, named, c), false, nil)
	default:
		t.Fatalf("%s is refused in state %v; the search roster runs accepted entries only", e.Name, state)
	}
}

// runTopicSearchRoster runs the accepted entries among entries as parallel
// subtests, when there are any.
func runTopicSearchRoster(t *testing.T, tg topicTarget, entries []testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	for _, e := range entries {
		t.Run(e.Name, func(t *testing.T) {
			t.Parallel()
			checkTopicSearchRosterEntry(t, tg, e, state)
		})
	}
}

// TestTopicIdentity_SearchRoster: every roster entry a state
// lets past the identity tier searches on both surfaces, in the enforced,
// disabled and visibility-missing states and in the one-shot-CLI-only config
// error state, over a world seeded through core. Refusals of search are the
// rows of TestTopicIdentity_EnforcedRoster and TestTopicIdentity_RosterOtherStates.
func TestTopicIdentity_SearchRoster(t *testing.T) {
	t.Parallel()
	roster := topicFullRoster()
	t.Run("enforced", func(t *testing.T) {
		t.Parallel()
		for _, rg := range testkit.MatrixRosterGroups(roster) {
			t.Run(rg.Name, func(t *testing.T) {
				t.Parallel()
				entries := topicSearchRosterAccepted(rg.Entries, testkit.TopicStateEnforced)
				d := startTopicSearchRoster(t, testkit.StartVisibilityMatrix, rg.Options(), entries, testkit.TopicStateEnforced)
				runTopicSearchRoster(t, matrixTopicTarget(d), entries, testkit.TopicStateEnforced)
			})
		}
	})
	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		listed := slices.DeleteFunc(slices.Clone(roster), func(e testkit.CallerRosterEntry) bool {
			return e.Poster == testkit.JSONLPosterID(testkit.JSONLHuman) && !e.HumanCaller
		})
		vis := topicDisabledVisibility(listed)
		entries := topicSearchRosterAccepted(listed, testkit.TopicStateDisabled)
		d := startTopicSearchRoster(t, testkit.StartStatusDeployment, testkit.MatrixOptions{Visibility: &vis}, entries, testkit.TopicStateDisabled)
		runTopicSearchRoster(t, matrixTopicTarget(d), entries, testkit.TopicStateDisabled)
	})
	t.Run("visibility config missing", func(t *testing.T) {
		t.Parallel()
		vis := testkit.VisibilityAbsent()
		entries := topicSearchRosterAccepted(roster, testkit.TopicStateVisibilityMissing)
		d := startTopicSearchRoster(t, testkit.StartStatusDeployment, testkit.MatrixOptions{Visibility: &vis}, entries, testkit.TopicStateVisibilityMissing)
		runTopicSearchRoster(t, matrixTopicTarget(d), entries, testkit.TopicStateVisibilityMissing)
	})
	t.Run("config error", func(t *testing.T) {
		t.Parallel()
		d := startBareConfigErrorTopicDeployment(t)
		entries := topicSearchRosterAccepted(roster, testkit.TopicStateConfigError)
		d.SeedTopics(t, testkit.TopicsConfigDefaults(), topicSearchRosterOwners(entries, testkit.TopicStateConfigError)...)
		tsRecordModel(t, d)
		runTopicSearchRoster(t, matrixTopicTarget(d), entries, testkit.TopicStateConfigError)
	})
}

// TestTopicIdentity_SearchBotsDoNotShareTopics: bot A holds the search
// world; bot B, searching with the key of one of A's Topics, gets
// `found: false` within it and no hit across Topics, and once B holds a Topic
// of that key it finds only its own value. Bot A's results do not change.
func TestTopicIdentity_SearchBotsDoNotShareTopics(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d, botA := tsStart(t)
	tg := matrixTopicTarget(d)
	botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		p := tsSearch(t, ctx, tg, tsIn(tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), testkit.TopicSearchKeyHarbor), botB)
		if p.Search.Found == nil || *p.Search.Found || len(p.Search.Results) != 0 || p.Search.NotYetSearchable == nil || *p.Search.NotYetSearchable != 0 {
			t.Fatalf("foreign Topic in %s: %+v", mode, p.Search)
		}
	}
	within := testkit.TopicSearchCases[3]
	acrossReq := tsLexical(within.Text)
	withinReq := tsIn(acrossReq, within.Key)

	wantA := tsSearch(t, ctx, tg, withinReq, botA)
	tsRequireHits(t, "bot A within", wantA, true, within.Want)

	for surface, r := range tg.results(t, ctx, withinReq, botB) {
		if r.Rejected() || r.Search == nil || r.Search.Found == nil || *r.Search.Found || len(r.Search.Results) != 0 || r.NextCursor() != "" {
			t.Errorf("%s: bot B within A's Topic: rejected %v (%q), page %+v; want found false and an empty page", surface, r.Rejected(), r.ErrorText, r.Search)
		}
	}
	tsRequireHits(t, "bot B across", tsSearch(t, ctx, tg, acrossReq, botB), false, nil)

	requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceCLI, topicAddReq(within.Key, testkit.TopicAddValueFirst), botB, testkit.TopicStoredOutcomes(1))
	own := []testkit.TopicSearchHit{{DisplayKey: within.Key, Value: testkit.TopicAddValueFirst}}
	tsRequireHits(t, "bot B within its own Topic", tsSearch(t, ctx, tg, withinReq, botB), true, own)
	tsRequireHits(t, "bot B across", tsSearch(t, ctx, tg, acrossReq, botB), false, own)

	if after := tsSearch(t, ctx, tg, withinReq, botA); string(after.Output) != string(wantA.Output) {
		t.Errorf("bot A within after bot B's add: %q; want the page unchanged, %q", after.Output, wantA.Output)
	}
}

// ---------------------------------------------------------------------
// Remove and delete rows
// ---------------------------------------------------------------------
//
// Remove and delete run inside the add roster's rows (checkTopicAddRosterEntry
// calls checkTopicRemoveDeleteRosterEntry last) so they share its deployments,
// which never seed usage figures. Each surface gets a Topic key of its own,
// made with an add, so the two results of one request are byte-comparable; the
// usage a cycle leaves is compared with the usage before it.

func topicRemoveReq(key string, values ...string) testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpRemove, Key: testkit.TopicKeyArg(key), Values: values}
}

func topicDeleteReq(key string) testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpDelete, Key: testkit.TopicKeyArg(key)}
}

// topicNaming is req naming owner (nil leaves `owner` absent).
func topicNaming(req testkit.TopicRequest, owner *string) testkit.TopicRequest {
	req.Owner = owner
	return req
}

// eachOn runs mk(surface) on every surface of tg as c and requires the
// results equivalent.
func (tg topicTarget) eachOn(t *testing.T, ctx context.Context, c testkit.SurfaceCaller, mk func(surface string) testkit.TopicRequest) map[string]testkit.TopicResult {
	t.Helper()
	res := map[string]testkit.TopicResult{}
	for _, name := range tg.names {
		res[name] = tg.on(t, ctx, name, mk(name), c)
	}
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("%s: %v", res[tg.names[0]].Op, err)
	}
	return res
}

// requireRemoveResult fails t unless every result is the accepted remove
// result with not_stored outcomes.
func requireRemoveResult(t *testing.T, res map[string]testkit.TopicResult, outcomes []string) {
	t.Helper()
	for surface, r := range res {
		if r.Rejected() || r.Remove == nil || !slices.Equal(r.Remove.Outcomes, outcomes) {
			t.Errorf("%s remove: %+v, want outcomes %v", surface, r, outcomes)
		}
	}
}

// requireDeleteResult fails t unless every result is the accepted delete
// result with state absent.
func requireDeleteResult(t *testing.T, res map[string]testkit.TopicResult) {
	t.Helper()
	for surface, r := range res {
		if r.Rejected() || r.Delete == nil || r.Delete.State != core.TopicStateAbsent {
			t.Errorf("%s delete: %+v, want absent", surface, r)
		}
	}
}

// topicWriteCycle makes a Topic of values on every surface of tg for c
// (naming owner), removes one value of it, removes it again, then deletes the
// Topic and deletes it again; and a second Topic is emptied by one remove. It
// returns once every Topic is gone, so the caller compares the usage.
func (tg topicTarget) topicWriteCycle(t *testing.T, ctx context.Context, c testkit.SurfaceCaller, owner *string, values []string) {
	t.Helper()
	keys := map[string]string{}
	for _, name := range tg.names {
		keys[name] = topicAddKey(t)
	}
	add := func(surface string) testkit.TopicRequest {
		return topicNaming(topicAddReq(keys[surface], values...), owner)
	}
	requireStoredValues(t, tg.eachOn(t, ctx, c, add), values)

	one := func(surface string) testkit.TopicRequest {
		return topicNaming(topicRemoveReq(keys[surface], values[0]), owner)
	}
	requireRemoveResult(t, tg.eachOn(t, ctx, c, one), testkit.TopicNotStoredOutcomes(1))
	requireRemoveResult(t, tg.eachOn(t, ctx, c, one), testkit.TopicNotStoredOutcomes(1))
	del := func(surface string) testkit.TopicRequest { return topicNaming(topicDeleteReq(keys[surface]), owner) }
	requireDeleteResult(t, tg.eachOn(t, ctx, c, del))
	requireDeleteResult(t, tg.eachOn(t, ctx, c, del))
	requireRemoveResult(t, tg.eachOn(t, ctx, c, one), testkit.TopicNotStoredOutcomes(1))

	requireStoredValues(t, tg.eachOn(t, ctx, c, add), values)
	all := func(surface string) testkit.TopicRequest {
		return topicNaming(topicRemoveReq(keys[surface], values...), owner)
	}
	requireRemoveResult(t, tg.eachOn(t, ctx, c, all), testkit.TopicNotStoredOutcomes(len(values)))
}

// checkTopicRemoveDeleteRosterEntry runs entry e's remove and delete rows
// against tg in state, the add rows' shape: a refused entry gets the one
// refusal whatever the call holds and changes nothing; an accepted bot writes
// its own Topics, is refused `owner` and changes nothing by it; admin needs a
// well-formed `owner` and then writes that owner's Topics.
func checkTopicRemoveDeleteRosterEntry(t *testing.T, tg topicTarget, e testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	ctx := t.Context()
	c := tg.caller(e)
	want := e.TopicExpectation(state)
	botA, botB := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
	probe := topicFreshOwner(t)
	values := topicAddValues()
	key := topicAddKey(t)
	shapes := func(owner *string) []testkit.TopicRequest {
		return []testkit.TopicRequest{
			topicNaming(topicRemoveReq(key, values...), owner),
			topicNaming(topicRemoveReq(key, ""), owner),
			topicNaming(topicDeleteReq(key), owner),
		}
	}
	switch want.Outcome {
	case testkit.TopicRefused:
		owners := []string{probe, botA, botB}
		if e.Declares == testkit.RosterDeclaresPoster {
			owners = append(owners, e.Poster)
		}
		before := tg.snapshot(t, ctx, owners...)
		for _, owner := range []*string{nil, testkit.TopicOwnerArg(probe), testkit.TopicOwnerArg(botA)} {
			for _, req := range shapes(owner) {
				tg.refusal(t, ctx, req, c, want.Refusal)
			}
		}
		tg.requireUnchanged(t, ctx, "a refused remove or delete", before)
	case testkit.TopicOwner:
		own := want.Owner
		before := tg.snapshot(t, ctx, own, botA, botB, probe)
		tg.topicWriteCycle(t, ctx, c, nil, values)
		for _, o := range topicDistinctOwners(own, botA, botB, probe) {
			if !sameUsage(before[o], tg.usageOf(t, ctx, o)) {
				t.Errorf("a write cycle by %s left owner %s's usage changed", e.Name, o)
			}
		}
		// Supplying `owner` is admin's alone: the bot's own name, another
		// bot's and the empty string alike, and the Topic is still there.
		kept := map[string]string{}
		for _, name := range tg.names {
			kept[name] = topicAddKey(t)
		}
		requireStoredValues(t, tg.eachOn(t, ctx, c, func(s string) testkit.TopicRequest { return topicAddReq(kept[s], values...) }), values)
		after := tg.snapshot(t, ctx, own, botB)
		for _, owner := range topicDistinctOwners(own, botB, "") {
			for _, req := range shapes(testkit.TopicOwnerArg(owner)) {
				tg.refusal(t, ctx, req, c, core.RefusalAdminCallerRequired)
			}
		}
		tg.requireUnchanged(t, ctx, "a remove or delete naming an owner", after)
		requireDeleteResult(t, tg.eachOn(t, ctx, c, func(s string) testkit.TopicRequest { return topicDeleteReq(kept[s]) }))
	case testkit.TopicAdmin:
		before := tg.snapshot(t, ctx, botA, botB, probe)
		// The owner is checked after the values, so the empty-value shape
		// (shapes[1]) would be refused for its value first.
		for _, owner := range []*string{nil, testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)} {
			want := core.TopicTextOwnerRequired
			if owner != nil {
				want = core.TopicTextOwnerMalformed
			}
			for i, req := range shapes(owner) {
				if i != 1 {
					tg.refusal(t, ctx, req, c, want)
				}
			}
		}
		tg.requireUnchanged(t, ctx, "an admin remove or delete that names no valid owner", before)
		tg.topicWriteCycle(t, ctx, c, testkit.TopicOwnerArg(probe), values)
		tg.requireUnchanged(t, ctx, "an admin write cycle", before)
	}
}

// Alias add and alias remove rows, in the add roster's shape: a refused entry gets the one
// refusal whatever the call holds and changes nothing; an accepted bot changes
// its own Topics, is refused `owner` and changes nothing by it; admin needs a
// well-formed `owner` and then changes that owner's Topics.

// requireAliasResults fails t unless every result is the accepted alias result
// with the expected state outcomes.
func requireAliasResults(t *testing.T, res map[string]testkit.TopicResult, outcomes ...string) {
	t.Helper()
	for surface, r := range res {
		amWant(t, surface+" "+string(r.Op), r, outcomes...)
	}
}

// topicAliasCycle makes a Topic of values on every surface of tg for c (naming
// owner), each under a key and an alias of its own (an alias is unique among
// an owner's keys, and the surfaces' Topics coexist), adds the alias by two
// spellings, removes it twice, adds it twice in one call, then deletes the
// Topic and finds both operations report not_set at every supplied position.
// It returns once every Topic is gone, so the caller compares the usage.
func (tg topicTarget) topicAliasCycle(t *testing.T, ctx context.Context, c testkit.SurfaceCaller, owner *string, values []string) {
	t.Helper()
	keys, aliases := map[string]string{}, map[string]string{}
	for _, name := range tg.names {
		keys[name], aliases[name] = topicAddKey(t), topicAddKey(t)
	}
	alias := func(op testkit.TopicOp, spell func(string) string, repeat int) func(string) testkit.TopicRequest {
		return func(surface string) testkit.TopicRequest {
			items := make([]string, repeat)
			for i := range items {
				items[i] = spell(aliases[surface])
			}
			return topicNaming(testkit.TopicAliasReq(op, keys[surface], items...), owner)
		}
	}
	same := func(s string) string { return s }
	added, already := core.TopicOutcomeSet, core.TopicOutcomeSet
	requireStoredValues(t, tg.eachOn(t, ctx, c, func(s string) testkit.TopicRequest {
		return topicNaming(topicAddReq(keys[s], values...), owner)
	}), values)
	requireAliasResults(t, tg.eachOn(t, ctx, c, alias(testkit.TopicOpAliasAdd, same, 1)), added)
	requireAliasResults(t, tg.eachOn(t, ctx, c, alias(testkit.TopicOpAliasAdd, strings.ToUpper, 1)), already)
	requireAliasResults(t, tg.eachOn(t, ctx, c, alias(testkit.TopicOpAliasRemove, same, 1)), core.TopicOutcomeNotSet)
	requireAliasResults(t, tg.eachOn(t, ctx, c, alias(testkit.TopicOpAliasRemove, same, 1)), core.TopicOutcomeNotSet)
	requireAliasResults(t, tg.eachOn(t, ctx, c, alias(testkit.TopicOpAliasAdd, same, 2)), added, core.TopicOutcomeSet)
	requireDeleteResult(t, tg.eachOn(t, ctx, c, func(s string) testkit.TopicRequest {
		return topicNaming(topicDeleteReq(keys[s]), owner)
	}))
	requireAliasResults(t, tg.eachOn(t, ctx, c, alias(testkit.TopicOpAliasAdd, same, 1)), core.TopicOutcomeNotSet)
	requireAliasResults(t, tg.eachOn(t, ctx, c, alias(testkit.TopicOpAliasRemove, same, 1)), core.TopicOutcomeNotSet)
}

// checkTopicAliasRosterEntry runs entry e's alias add and alias remove rows
// against tg in state.
func checkTopicAliasRosterEntry(t *testing.T, tg topicTarget, e testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	ctx := t.Context()
	c := tg.caller(e)
	want := e.TopicExpectation(state)
	botA, botB := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
	probe := topicFreshOwner(t)
	values := topicAddValues()
	key := topicAddKey(t)
	// The shapes of each operation: with an alias, with none given and with an
	// invalid one, each naming no owner or one.
	shapes := func(owner *string) []testkit.TopicRequest {
		var out []testkit.TopicRequest
		for _, op := range topicAliasOps {
			out = append(out,
				topicNaming(testkit.TopicAliasReq(op, key, testkit.TopicAliasWombat), owner),
				topicNaming(testkit.TopicAliasReq(op, key), owner),
				topicNaming(testkit.TopicAliasReq(op, key, ""), owner))
		}
		return out
	}
	switch want.Outcome {
	case testkit.TopicRefused:
		owners := []string{probe, botA, botB}
		if e.Declares == testkit.RosterDeclaresPoster {
			owners = append(owners, e.Poster)
		}
		before := tg.snapshot(t, ctx, owners...)
		// The identity tier precedes every other check, the aliases' own
		// refusals included.
		for _, owner := range []*string{nil, testkit.TopicOwnerArg(probe), testkit.TopicOwnerArg(botA)} {
			for _, req := range shapes(owner) {
				tg.refusal(t, ctx, req, c, want.Refusal)
			}
		}
		tg.requireUnchanged(t, ctx, "a refused alias add or remove", before)
	case testkit.TopicOwner:
		own := want.Owner
		before := tg.snapshot(t, ctx, own, botA, botB, probe)
		tg.topicAliasCycle(t, ctx, c, nil, values)
		for _, o := range topicDistinctOwners(own, botA, botB, probe) {
			if !sameUsage(before[o], tg.usageOf(t, ctx, o)) {
				t.Errorf("an alias cycle by %s left owner %s's usage changed", e.Name, o)
			}
		}
		// Supplying `owner` is admin's alone: the bot's own name, another
		// bot's and the empty string alike.
		after := tg.snapshot(t, ctx, own, botB)
		for _, owner := range topicDistinctOwners(own, botB, "") {
			for _, req := range shapes(testkit.TopicOwnerArg(owner)) {
				tg.refusal(t, ctx, req, c, core.RefusalAdminCallerRequired)
			}
		}
		tg.requireUnchanged(t, ctx, "an alias add or remove naming an owner", after)
	case testkit.TopicAdmin:
		before := tg.snapshot(t, ctx, botA, botB, probe)
		// No owner is refused at tier 4, before the aliases; a malformed owner
		// at tier 5, after them: no alias at all gets its own text first.
		for _, op := range topicAliasOps {
			tg.refusal(t, ctx, testkit.TopicAliasReq(op, key, testkit.TopicAliasWombat), c, core.TopicTextOwnerRequired)
			tg.refusal(t, ctx, testkit.TopicAliasReq(op, key), c, core.TopicTextOwnerRequired)
			tg.refusal(t, ctx, topicNaming(testkit.TopicAliasReq(op, key, testkit.TopicAliasWombat), testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)), c, core.TopicTextOwnerMalformed)
			tg.refusal(t, ctx, topicNaming(testkit.TopicAliasReq(op, key), testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)), c, core.TopicTextAliasesNoneGiven)
		}
		tg.requireUnchanged(t, ctx, "an admin alias call that names no valid owner", before)
		tg.topicAliasCycle(t, ctx, c, testkit.TopicOwnerArg(probe), values)
		tg.requireUnchanged(t, ctx, "an admin alias cycle", before)
	}
}

// topicAliasOps are the two alias operations.
var topicAliasOps = []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove}

// TestTopicIdentity_AliasOfAnotherBotsKeyFindsNothing: bot A naming a
// key only bot B holds, with an alias add and an alias remove of an alias bot
// B holds, gets not_set on both surfaces and changes nothing; bot B's
// Topic keeps its key set and its usage, and bot A's usage is unchanged.
func TestTopicIdentity_AliasOfAnotherBotsKeyFindsNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	tg := matrixTopicTarget(d)
	botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
	botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
	key, alias := topicAddKey(t), topicAddKey(t)
	values := topicAddValues()

	requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceCLI, topicAddReq(key, values...), botB, testkit.TopicStoredOutcomes(len(values)))
	r := tg.on(t, ctx, testkit.StatusSurfaceMCP, testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, alias), botB)
	amWant(t, "bot B's own alias add", r, core.TopicOutcomeSet)
	bUsage := topicUsageAfter(tg.caps, []string{key, values[0], values[1]})
	bUsage.BytesUsed += int64(len(alias))
	tg.usage(t, ctx, topicUsageReq(), botB, bUsage)
	aUsage := topicUsageAfter(tg.caps)
	tg.usage(t, ctx, topicUsageReq(), botA, aUsage)

	// Bot A names bot B's key, its alias, and an alias bot B does not hold.
	for _, req := range []testkit.TopicRequest{
		testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, topicAddKey(t)),
		testkit.TopicAliasReq(testkit.TopicOpAliasAdd, alias, topicAddKey(t)),
		testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, alias),
		testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key, alias),
		testkit.TopicAliasReq(testkit.TopicOpAliasRemove, alias, key),
		testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key, key),
	} {
		requireAliasResults(t, tg.results(t, ctx, req, botA), testkit.TopicNotSetOutcomes(len(req.Aliases))...)
	}
	tg.usage(t, ctx, topicUsageReq(), botA, aUsage)
	tg.usage(t, ctx, topicUsageReq(), botB, bUsage)
	for surface, r := range tg.results(t, ctx, kvGetReq(key), botB) {
		if r.Rejected() || r.Get == nil || !r.Get.Found || r.Get.DisplayKey != key || !slices.Equal(r.Get.Aliases, []string{alias}) {
			t.Errorf("%s: bot B's Topic after bot A's calls: rejected %v (%q), get %+v; want it found with the one alias", surface, r.Rejected(), r.ErrorText, r.Get)
		}
	}
	// Bot A has no Topic of its own under either key.
	for surface, r := range tg.results(t, ctx, kvGetReq(alias), botA) {
		if r.Rejected() || r.Get == nil || r.Get.Found {
			t.Errorf("%s: bot A's get of bot B's alias: rejected %v (%q), get %+v; want found false", surface, r.Rejected(), r.ErrorText, r.Get)
		}
	}
}

// checkTopicMergeRosterEntry keeps merge in every caller/deployment roster.
func checkTopicMergeRosterEntry(t *testing.T, tg topicTarget, e testkit.CallerRosterEntry, state testkit.TopicDeploymentState) {
	t.Helper()
	ctx := t.Context()
	c := tg.caller(e)
	want := e.TopicExpectation(state)
	keys := testkit.TopicAddKeys(2)
	req := testkit.TopicMergeReq(keys[0], keys[1])
	switch want.Outcome {
	case testkit.TopicRefused:
		for _, r := range []testkit.TopicRequest{req, {Op: testkit.TopicOpMerge}, topicNaming(req, testkit.TopicOwnerArg(testkit.TopicUsageBotTwo.Owner))} {
			tg.refusal(t, ctx, r, c, want.Refusal)
		}
	case testkit.TopicOwner:
		for _, o := range topicDistinctOwners(want.Owner, testkit.TopicUsageBotTwo.Owner, "") {
			tg.refusal(t, ctx, topicNaming(req, testkit.TopicOwnerArg(o)), c, core.RefusalAdminCallerRequired)
		}
		for _, r := range tg.run(t, ctx, req, c) {
			requireCanonical(t, "unknown merge", r, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingBoth})
		}
	case testkit.TopicAdmin:
		tg.refusal(t, ctx, req, c, core.TopicTextOwnerRequired)
		tg.refusal(t, ctx, topicNaming(req, testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)), c, core.TopicTextOwnerMalformed)
	}
}

func TestTopicIdentity_MergeCannotReachAnotherOwner(t *testing.T) {
	t.Parallel()
	d := kvStart(t, nil)
	ctx := t.Context()
	keys := testkit.TopicAddKeys(2)
	a, b := kvBot(d), testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
	for _, k := range keys {
		r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(k, testkit.TopicAddValueFirst), b)
		if r.Rejected() {
			t.Fatal("seed bot B")
		}
	}
	own := topicAddKey(t)
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(own, testkit.TopicAddValueSecond))
	before := bulkSnapshot(t, ctx, d, b, keys...)
	for _, tc := range []struct{ into, from, missing string }{{own, keys[0], core.TopicMissingFromKey}, {keys[0], own, core.TopicMissingIntoKey}, {keys[0], keys[1], core.TopicMissingBoth}} {
		results := d.Topic(t, ctx, testkit.TopicMergeReq(tc.into, tc.from), a)
		if err := testkit.CheckTopicEquivalence(results); err != nil {
			t.Error(err)
		}
		for _, r := range results {
			requireCanonical(t, "owner isolated merge", r, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: tc.missing})
		}
	}
	requireSnapshot(t, "bot B unchanged", bulkSnapshot(t, ctx, d, b, keys...), before)
}

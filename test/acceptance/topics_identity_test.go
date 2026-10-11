package acceptance

// The Topic caller-identity matrix over the real binaries (Topics SRD
// SR-1.1, SR-17.3, SR-5.9; Epic 5b): `recall topic usage` as a one-shot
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
//   - TestTopicIdentity_RosterOtherStates: the same matrix in disabled
//     mode, with no visibility.yaml, in open mode (every entry refused)
//     and under a config error (one-shot CLI only: serve refuses to
//     start; only admin proceeds). The unresolved state has no real
//     binary equivalent and stays a unit-level row.
//   - TestTopicIdentity_RefusalBytesIdenticalAcrossCauses: nothing
//     declared, an unknown poster, a wrong secret, open mode and a config
//     error leave byte-identical outcomes on each surface, echoing no
//     declaration and no owner.
//   - TestTopicIdentity_OutcomeIgnoresVisibilityConfig (SR-1.2, II-3):
//     with human_callers fixed, grants, denies, membership_max_age and
//     enforce change no caller's outcome.
//   - TestTopicIdentity_AdminSecretAsOwnerAndRotation: the admin secret
//     (MCP) and a wrong strong secret (CLI) named as `owner` are only a
//     malformed owner, and after the secrets file changes MCP keeps the
//     admin secret serve started with while the CLI follows the file on
//     each call.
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
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// topicStepTimeout bounds one roster row's calls.
const topicStepTimeout = 2 * time.Minute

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
}

// matrixTopicTarget is d as a target, with the default caps.
func matrixTopicTarget(d *testkit.MatrixDeployment) topicTarget {
	tg := topicTarget{surfaces: 2, caps: testkit.TopicsConfigDefaults(), caller: d.Caller}
	if d.Serve == nil {
		tg.surfaces = 1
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
		caps:     testkit.TopicsConfigDefaults(),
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
	ctx := topicStepCtx(t)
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
	case testkit.TopicAdmin:
		tg.refusal(t, ctx, topicUsageReq(), c, core.TopicTextOwnerRequired)
		tg.refusal(t, ctx, topicOwnerReq(testkit.CallerMalformedPosterID), c, core.TopicTextOwnerMalformed)
		tg.usage(t, ctx, topicOwnerReq(testkit.CallerUnknownPosterID), c, topicUsageOf(testkit.CallerUnknownPosterID, tg.caps))
		for _, s := range testkit.TopicUsageSeeds {
			tg.usage(t, ctx, topicOwnerReq(s.Owner), c, topicUsageOf(s.Owner, tg.caps))
		}
	}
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
	roster := topicFullRoster()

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
		runTopicRoster(t, matrixTopicTarget(d), roster, testkit.TopicStateVisibilityMissing)
	})
	t.Run("open", func(t *testing.T) {
		t.Parallel()
		srv := startOpenTopicServe(t)
		runTopicRoster(t, openTopicTarget(t, srv), roster, testkit.TopicStateOpen)
	})
	t.Run("config error", func(t *testing.T) {
		t.Parallel()
		d := startConfigErrorTopicDeployment(t)
		runTopicRoster(t, matrixTopicTarget(d), roster, testkit.TopicStateConfigError)
	})
}

// startOpenTopicServe serves an open-mode deployment (no connector
// instance) with a secrets file and the seeded owners.
func startOpenTopicServe(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: h.StateDir, Secrets: &testkit.SecretsFixture{}})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	seedTopicOwners(t, srv.StateDir)
	return srv
}

// startConfigErrorTopicDeployment is a connector deployment whose
// connectors.yaml is invalid: serve is never started (it would refuse), so
// only the one-shot CLI answers.
func startConfigErrorTopicDeployment(t *testing.T) *testkit.MatrixDeployment {
	t.Helper()
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true})
	d.SetConnectors(t, testkit.ConnectorsInvalidUnknownKey())
	seedTopicOwners(t, d.StateDir)
	return d
}

func TestTopicIdentity_RefusalBytesIdenticalAcrossCauses(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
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
	ctx := topicStepCtx(t)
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
		if d.Serve == nil {
			d.Start(t)
		}
		seedTopicOwners(t, d.StateDir)
		got := map[string]string{}
		for _, e := range callers {
			for _, req := range []testkit.TopicRequest{topicUsageReq(), topicOwnerReq(testkit.TopicUsageBotOne.Owner)} {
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
				got[e.Name+"/"+topicOwnerKey(req)] = text + "|" + outcome
			}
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
	// admin fails to name none and reads the owner it names.
	for _, e := range callers {
		noOwner, named := baseline[e.Name+"/"+topicOwnerKey(topicUsageReq())], baseline[e.Name+"/"+topicOwnerKey(topicOwnerReq(""))]
		switch e.TopicExpectation(testkit.TopicStateEnforced).Outcome {
		case testkit.TopicRefused:
			if !strings.HasSuffix(noOwner, "|refused") || !strings.HasSuffix(named, "|refused") {
				t.Errorf("%s: baseline %q / %q; want both refused", e.Name, noOwner, named)
			}
		case testkit.TopicOwner:
			if !strings.HasSuffix(noOwner, "|ok") || !strings.HasSuffix(named, "|refused") {
				t.Errorf("%s: baseline %q / %q; want it to read, and be refused naming an owner", e.Name, noOwner, named)
			}
		case testkit.TopicAdmin:
			if !strings.HasSuffix(noOwner, "|refused") || !strings.HasSuffix(named, "|ok") {
				t.Errorf("%s: baseline %q / %q; want it refused naming none, and to read naming one", e.Name, noOwner, named)
			}
		}
	}
}

func topicOwnerKey(req testkit.TopicRequest) string {
	if req.Owner == nil {
		return "-"
	}
	return "owner"
}

func TestTopicIdentity_AdminSecretAsOwnerAndRotation(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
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

package core_test

// Scope: upgrade-count redaction in query and annotate refusal texts
// (SR-14.2; audience.go withholdsUpgradeCounts, access.go
// withoutAccessGate, withoutWriteGate and combineGates) at the unit level.
// During an upgrade window the availability and ingest gates refuse with
// availability.FormatUpgradeReason's counted text; only an admin or
// open-mode audience may read it, every other audience that proceeds past
// the caller gate gets the bare availability.ReasonUpgradeInProgress.
//
//   - TestUpgradeRefusalRedaction_PerAudience: audience (enforced admin,
//     enforced accepted bot, disabled-mode admin, disabled-mode undeclared
//     and accepted bot, open mode undeclared and declaring a poster) x
//     entry point (Query; QueryPage and QueryPageStateDir, fresh and
//     continuing a cursor taken before the window; Annotate and
//     AnnotateStateDir), under the gated decision every surface passes.
//     The StateDir entry points hand the audience on through two seams
//     (QueryPageStateDir to QueryPage to Query), so each seam is pinned.
//     A non-upgrade reason stays verbatim for a withholding audience.
//     Annotate is admin only (b.hat): every withholding audience is a
//     non-admin in a connector deployment, so its annotate gets the
//     admin-only refusal ahead of the ingest gate and never reaches a
//     reason at all; admin and open mode get the counted reason.
//   - TestUpgradeRefusalRedaction_CombinedGates: a gated decision and a
//     deployment option on one call: the audience withholds when either
//     gate's does, and a later non-withholding gate never undoes it.
//     On annotate, either deployment refusing the declaration as admin
//     gives the admin-only refusal instead.
//
// Not here: status redaction (status_scoping_test.go, visibility_test.go
// TestVisibility_StatusTable), refused callers' refusal texts
// (access_precedence_test.go) and the surfaces' rendering of the reason
// (test/acceptance/status_upgrade_redaction_test.go).
//
// Helpers use the UR suffix. The fixture, states and secrets are
// status_scoping_test.go's (loadStatusFixtureSS, statesSS,
// newStatusSecretsSS), the counts visibility_test.go's (visUpgradeDoneV,
// visUpgradeTotalV), stubAvailability query_refusal_test.go's and
// browseCaptureRequest query_log_capture_test.go's.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// countedReasonUR is the upgrade refusal reason with its counts.
var countedReasonUR = availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: visUpgradeDoneV, Total: visUpgradeTotalV})

// stubIngestUR is an ingest gate that refuses with reason.
type stubIngestUR struct{ reason string }

func (g stubIngestUR) IngestRefusalReason(context.Context) (string, bool) { return g.reason, true }

// envUR is what every entry point of one test runs against.
type envUR struct {
	t      *testing.T
	s      *store.Store
	dir    string
	target int64
}

func newEnvUR(t *testing.T, fx *statusFixtureSS) envUR {
	t.Helper()
	items, err := fx.h.Store.ListItems(context.Background(), store.ListFilter{})
	if err != nil || len(items) == 0 {
		t.Fatalf("premise: ListItems = %d item(s), %v; want the fixture's items", len(items), err)
	}
	return envUR{t: t, s: fx.h.Store, dir: fx.h.StateDir, target: items[0].ID}
}

// entryUR is one query or annotate entry point. run calls it with the
// availability gate (query) or ingest gate (annotate) refusing with
// reason, and returns the refusal's reason.
type entryUR struct {
	name string
	run  func(e envUR, vis core.Visibility, qo []core.QueryOption, ao []core.AnnotateOption, decl core.CallerDeclaration, reason string) string
}

// cursorUR is the cursor of a one-item browse page taken while the
// availability gate is up: a chain begun before the window.
func (e envUR) cursorUR(vis core.Visibility, qo []core.QueryOption, decl core.CallerDeclaration) string {
	e.t.Helper()
	req := browseCaptureRequest(e.t, 1, 0)
	req.Caller = decl
	opts := append(append([]core.QueryOption(nil), qo...), core.WithAvailability(&stubAvailability{}))
	p, err := core.QueryPage(context.Background(), e.s, req, vis, opts...)
	if err != nil || p == nil || p.NextCursor == nil {
		e.t.Fatalf("premise: page 1 before the window = %+v, %v; want a page with a cursor", p, err)
	}
	return *p.NextCursor
}

// queryReasonUR is err's query refusal reason.
func queryReasonUR(t *testing.T, err error) string {
	t.Helper()
	return asRefusal(t, err).Reason
}

// ingestReasonUR is err's ingest refusal reason, or
// core.RefusalAdminCallerRequired when err is annotate's admin-only
// refusal (checked whole by assertOperatorRefusalOA).
func ingestReasonUR(t *testing.T, err error) string {
	t.Helper()
	var operator *core.OperatorRefusalError
	if errors.As(err, &operator) {
		assertOperatorRefusalOA(t, err, "")
		return core.RefusalAdminCallerRequired
	}
	var refusal *core.IngestRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("expected *core.IngestRefusalError, got %T (%v)", err, err)
	}
	return refusal.Reason
}

// entriesUR are every query and annotate entry point.
func entriesUR() []entryUR {
	ctx := context.Background()
	refuse := func(qo []core.QueryOption, reason string) []core.QueryOption {
		return append(append([]core.QueryOption(nil), qo...), core.WithAvailability(&stubAvailability{reason: reason, refuse: true}))
	}
	closed := func(ao []core.AnnotateOption, reason string) []core.AnnotateOption {
		return append(append([]core.AnnotateOption(nil), ao...), core.WithIngestAvailability(stubIngestUR{reason: reason}))
	}
	fresh := func(e envUR, decl core.CallerDeclaration) core.PageRequest {
		req := browseCaptureRequest(e.t, 1, 0)
		req.Caller = decl
		return req
	}
	annotate := func(e envUR, decl core.CallerDeclaration) core.AnnotateRequest {
		return core.AnnotateRequest{Ref: core.ItemRefByID(e.target), Tags: []string{"upgrade-redaction-unwritten"}, Caller: decl}
	}
	return []entryUR{
		{"Query", func(e envUR, vis core.Visibility, qo []core.QueryOption, _ []core.AnnotateOption, decl core.CallerDeclaration, reason string) string {
			_, err := core.Query(ctx, e.s, core.QueryRequest{K: 1, Mode: coretype.RetrievalModeBrowse, Caller: decl}, vis, refuse(qo, reason)...)
			return queryReasonUR(e.t, err)
		}},
		{"QueryPage fresh", func(e envUR, vis core.Visibility, qo []core.QueryOption, _ []core.AnnotateOption, decl core.CallerDeclaration, reason string) string {
			_, err := core.QueryPage(ctx, e.s, fresh(e, decl), vis, refuse(qo, reason)...)
			return queryReasonUR(e.t, err)
		}},
		{"QueryPage continued", func(e envUR, vis core.Visibility, qo []core.QueryOption, _ []core.AnnotateOption, decl core.CallerDeclaration, reason string) string {
			req := core.PageRequest{Cursor: e.cursorUR(vis, qo, decl), Caller: decl}
			_, err := core.QueryPage(ctx, e.s, req, vis, refuse(qo, reason)...)
			return queryReasonUR(e.t, err)
		}},
		{"QueryPageStateDir fresh", func(e envUR, vis core.Visibility, qo []core.QueryOption, _ []core.AnnotateOption, decl core.CallerDeclaration, reason string) string {
			_, err := core.QueryPageStateDir(ctx, e.dir, fresh(e, decl), vis, refuse(qo, reason)...)
			return queryReasonUR(e.t, err)
		}},
		{"QueryPageStateDir continued", func(e envUR, vis core.Visibility, qo []core.QueryOption, _ []core.AnnotateOption, decl core.CallerDeclaration, reason string) string {
			req := core.PageRequest{Cursor: e.cursorUR(vis, qo, decl), Caller: decl}
			_, err := core.QueryPageStateDir(ctx, e.dir, req, vis, refuse(qo, reason)...)
			return queryReasonUR(e.t, err)
		}},
		{"Annotate", func(e envUR, vis core.Visibility, _ []core.QueryOption, ao []core.AnnotateOption, decl core.CallerDeclaration, reason string) string {
			_, err := core.Annotate(ctx, e.s, annotate(e, decl), vis, closed(ao, reason)...)
			return ingestReasonUR(e.t, err)
		}},
		{"AnnotateStateDir", func(e envUR, vis core.Visibility, _ []core.QueryOption, ao []core.AnnotateOption, decl core.CallerDeclaration, reason string) string {
			_, err := core.AnnotateStateDir(ctx, e.dir, annotate(e, decl), vis, closed(ao, reason)...)
			return ingestReasonUR(e.t, err)
		}},
	}
}

// statesByNameUR indexes the status table's states by name.
func statesByNameUR(states []statusStateSS) map[string]statusStateSS {
	out := make(map[string]statusStateSS, len(states))
	for _, st := range states {
		out[st.name] = st
	}
	return out
}

// assertReasonUR requires got to be the counted reason when counts, else
// the bare one, with no count in any form.
func assertReasonUR(t *testing.T, got string, counts bool) {
	t.Helper()
	if got == core.RefusalAdminCallerRequired {
		t.Errorf("refusal %q, want an upgrade reason: the call was refused as admin only", got)
		return
	}
	want := availability.ReasonUpgradeInProgress
	if counts {
		want = countedReasonUR
	}
	if got != want {
		t.Errorf("refusal reason %q, want %q", got, want)
	}
	if !counts {
		for _, n := range []int{visUpgradeDoneV, visUpgradeTotalV} {
			if strings.Contains(got, fmt.Sprint(n)) {
				t.Errorf("refusal reason %q carries the upgrade count %d", got, n)
			}
		}
	}
}

// TestUpgradeRefusalRedaction_PerAudience: see the file comment. Rows
// run in sequence: the states load the admin secret from the test's own
// secrets files.
func TestUpgradeRefusalRedaction_PerAudience(t *testing.T) {
	if countedReasonUR == availability.ReasonUpgradeInProgress || !strings.HasPrefix(countedReasonUR, availability.ReasonUpgradeInProgress) {
		t.Fatalf("premise: the counted reason %q is not the bare reason plus counts", countedReasonUR)
	}
	fx := loadStatusFixtureSS(t)
	sec := newStatusSecretsSS(t)
	st := statesByNameUR(fx.statesSS(t, sec, fx.h.JSONL.Clock))
	env := newEnvUR(t, fx)
	admin := core.DeclareCaller(sec.strong.AdminSecret.Reveal())
	bot := core.DeclareCaller(statusBotSS.Poster)

	// adminOnly: the audience is a non-admin in a connector deployment,
	// so its annotate gets the admin-only refusal (b.hat).
	audiences := []struct {
		name      string
		d         core.Deployment
		decl      core.CallerDeclaration
		counts    bool
		adminOnly bool
	}{
		{"enforced/admin", st[stEnforcedSS].d, admin, true, false},
		{"enforced/accepted bot", st[stEnforcedSS].d, bot, false, true},
		{"disabled/admin", st[stDisabledSS].d, admin, true, false},
		{"disabled/nothing declared", st[stDisabledSS].d, core.CallerDeclaration{}, false, true},
		{"disabled/accepted bot", st[stDisabledSS].d, bot, false, true},
		{"open/nothing declared", st[stOpenSS].d, core.CallerDeclaration{}, true, false},
		{"open/poster declared", st[stOpenSS].d, bot, true, false},
	}
	for _, a := range audiences {
		for _, e := range entriesUR() {
			t.Run(a.name+"/"+e.name, func(t *testing.T) {
				env := env
				env.t = t
				got := e.run(env, core.GatedVisibility(a.d), nil, nil, a.decl, countedReasonUR)
				if a.adminOnly && isAnnotateUR(e) {
					if got != core.RefusalAdminCallerRequired {
						t.Errorf("annotate refusal %q, want the admin-only refusal %q", got, core.RefusalAdminCallerRequired)
					}
					return
				}
				assertReasonUR(t, got, a.counts)
			})
		}
	}

	// A withholding audience gets every other reason verbatim (its
	// annotate, admin only, gets the admin-only refusal).
	for _, e := range entriesUR() {
		t.Run("enforced/accepted bot/non-upgrade reason/"+e.name, func(t *testing.T) {
			env := env
			env.t = t
			reason, want := availability.ReasonEmbedderDown, availability.ReasonEmbedderDown
			if isAnnotateUR(e) {
				// Admin only: refused before the ingest gate's reason.
				reason, want = testkit.FakeIngestGateReason, core.RefusalAdminCallerRequired
			}
			if got := e.run(env, core.GatedVisibility(st[stEnforcedSS].d), nil, nil, bot, reason); got != want {
				t.Errorf("refusal %q, want %q verbatim", got, want)
			}
		})
	}
}

// isAnnotateUR reports whether e is an annotate entry point.
func isAnnotateUR(e entryUR) bool { return strings.HasPrefix(e.name, "Annotate") }

// TestUpgradeRefusalRedaction_CombinedGates: one call carrying a gated
// decision and a deployment option (core.WithDeployment,
// core.WithWriteDeployment) withholds the counts when either gate's
// audience does, whichever runs first; it keeps them only when neither
// does. The strong admin secret declared to the disabled deployment
// holding the weak secret is a disabled-mode non-admin, so one
// declaration is admin to one gate and non-admin to the other.
func TestUpgradeRefusalRedaction_CombinedGates(t *testing.T) {
	fx := loadStatusFixtureSS(t)
	sec := newStatusSecretsSS(t)
	st := statesByNameUR(fx.statesSS(t, sec, fx.h.JSONL.Clock))
	env := newEnvUR(t, fx)
	admin := core.DeclareCaller(sec.strong.AdminSecret.Reveal())
	enforced, disabledWeak, open := st[stEnforcedSS].d, st[stDisabledSS].insecure, st[stOpenSS].d

	// Every withholding case declares a non-admin to one of its two
	// connector deployments, so its annotate gets the admin-only refusal
	// (b.hat).
	cases := []struct {
		name          string
		gated, option core.Deployment
		decl          core.CallerDeclaration
		counts        bool
	}{
		{"admin gated, disabled non-admin option", enforced, disabledWeak, admin, false},
		{"disabled non-admin gated, admin option", disabledWeak, enforced, admin, false},
		{"open gated, disabled undeclared option", open, st[stDisabledSS].d, core.CallerDeclaration{}, false},
		{"disabled undeclared gated, open option", st[stDisabledSS].d, open, core.CallerDeclaration{}, false},
		{"admin gated, open option", enforced, open, admin, true},
		{"open gated, admin option", open, enforced, admin, true},
	}
	for _, c := range cases {
		for _, e := range entriesUR() {
			t.Run(c.name+"/"+e.name, func(t *testing.T) {
				env := env
				env.t = t
				qo := []core.QueryOption{core.WithDeployment(c.option)}
				ao := []core.AnnotateOption{core.WithWriteDeployment(c.option)}
				got := e.run(env, core.GatedVisibility(c.gated), qo, ao, c.decl, countedReasonUR)
				if !c.counts && isAnnotateUR(e) {
					if got != core.RefusalAdminCallerRequired {
						t.Errorf("annotate refusal %q, want the admin-only refusal %q", got, core.RefusalAdminCallerRequired)
					}
					return
				}
				assertReasonUR(t, got, c.counts)
			})
		}
	}
}

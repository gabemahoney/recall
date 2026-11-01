package acceptance

// Upgrade-count redaction in connector deployments: during an upgrade window
// the done and total counts reach only
// admin; every other caller gets the bare "upgrade in progress" in status
// (JSON and table) and in query and annotate refusal texts.
//
// Over the testkit status fixture (testkit.StartStatusDeployment, served),
// once enforced and once in disabled mode, with a durable upgrade row of
// positive done and total seeded after serve started (MatrixDeployment
// .SeedUpgrade), on the CLI (a standalone one-shot against the same state
// directory) and over MCP:
//
//   - status: an accepted bot, an undeclared caller and a not-recognized
//     declaration (enforced), and the undeclared and accepted callers of
//     disabled mode, see the in-progress flag alone (the redacted upgrade
//     object) and both path reasons equal to
//     availability.ReasonUpgradeInProgress, with the bare table line;
//     admin sees availability.FormatUpgradeReason of the seeded row and
//     the counts, in JSON and table; both surfaces agree;
//   - query refusals in every mode, fresh and continuing a cursor taken
//     before the upgrade began: an accepted bot (enforced) and a
//     disabled-mode non-admin get the bare reason, admin the counted one,
//     the same reason line on both surfaces;
//   - annotate refusals by internal and by external ID: admin the counted
//     reason, byte-identical on both surfaces; an accepted bot, refused
//     as admin only before the upgrade gate, "admin caller
//     required" and no upgrade text;
//   - an undeclared caller's query in enforced mode gets its caller
//     refusal, never an upgrade text.
//
// Every non-admin output is scanned for the seeded counts in any
// rendered form, once the values that can hold a count's digits by
// chance (redactionUnrelated) are masked. Open-mode upgrade reporting,
// where the counts stay, is pinned by status_upgrade_in_progress_test.go
// and the offline-window tests, unchanged. Which caller sees which
// conversation during the window is the visibility matrix's job.

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// The seeded upgrade progress: counts distinctive enough to scan for
// once redactionUnrelated is masked.
const (
	redactionSeedDone  = 271828
	redactionSeedTotal = 314159
)

// redactionUnrelated are the values in an output that can hold a seeded
// count's digits by chance, masked in this order before the scan: any
// UUID (the random request_id a query refusal prints, on both surfaces;
// annotate and caller refusals print none), then any number with more
// digits than the longer seed (a snapshot's age_seconds, which grows
// with the wall clock). The width derives from the seeds, so a bare
// count is never masked whatever its length. Neither is a count, so
// masking them hides no leak.
var redactionUnrelated = []*regexp.Regexp{
	regexp.MustCompile(`(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`),
	regexp.MustCompile(fmt.Sprintf(`[0-9]{%d,}`,
		max(len(fmt.Sprint(redactionSeedDone)), len(fmt.Sprint(redactionSeedTotal)))+1)),
}

// redactionProgress is the seeded row as availability reads it.
var redactionProgress = availability.UpgradeProgress{InProgress: true, Done: redactionSeedDone, Total: redactionSeedTotal}

// redactionForbidden are the seeded counts in every rendered form: the
// reason's progress fragment, the table line, the pair and each count.
func redactionForbidden() []string {
	return []string{
		strings.TrimPrefix(availability.FormatUpgradeReason(redactionProgress), availability.ReasonUpgradeInProgress),
		fmt.Sprintf(testkit.StatusTableUpgradeCountsFormat, redactionSeedDone, redactionSeedTotal),
		fmt.Sprintf("%d of %d", redactionSeedDone, redactionSeedTotal),
		fmt.Sprint(redactionSeedDone),
		fmt.Sprint(redactionSeedTotal),
	}
}

// redactionCaller is one caller of the redaction scenarios.
type redactionCaller struct {
	name   string
	caller testkit.SurfaceCaller
	admin  bool
}

// TestUpgradeRedaction_ConnectorDeployment runs the enforced and the
// disabled-mode scenarios (see the file comment), one deployment each.
func TestUpgradeRedaction_ConnectorDeployment(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name     string
		vis      *testkit.VisibilityFixture
		status   func(d *testkit.MatrixDeployment) []redactionCaller
		queriers func(d *testkit.MatrixDeployment) []redactionCaller
	}{
		{
			name: "enforced",
			status: func(d *testkit.MatrixDeployment) []redactionCaller {
				return []redactionCaller{
					{name: "accepted bot", caller: testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne))},
					{name: "undeclared"},
					{name: "not recognized", caller: testkit.CallerLiteral(testkit.CallerUnknownPosterID)},
					{name: "admin", caller: d.Admin(), admin: true},
				}
			},
			queriers: func(d *testkit.MatrixDeployment) []redactionCaller {
				return []redactionCaller{
					{name: "accepted bot", caller: testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne))},
					{name: "admin", caller: d.Admin(), admin: true},
				}
			},
		},
		{
			name: "disabled",
			vis:  ptr(testkit.VisibilityDisabled()),
			status: func(d *testkit.MatrixDeployment) []redactionCaller {
				return []redactionCaller{
					{name: "undeclared"},
					{name: "accepted bot", caller: testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne))},
					{name: "admin", caller: d.Admin(), admin: true},
				}
			},
			queriers: func(*testkit.MatrixDeployment) []redactionCaller {
				return []redactionCaller{{name: "undeclared"}}
			},
		},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{Visibility: mode.vis})
			secrets := []testkit.TestSecret{d.Secrets.AdminSecret, d.WrongSecretValue()}

			// Cursors taken before the upgrade began, one per querier and
			// surface, for the continued refusals.
			queriers := mode.queriers(d)
			cursors := map[string]map[string]string{}
			for _, q := range queriers {
				cursors[q.name] = redactionCursors(t, ctx, d, q)
			}

			d.SeedUpgrade(t, redactionSeedDone, redactionSeedTotal)
			counted := availability.FormatUpgradeReason(redactionProgress)

			for _, c := range mode.status(d) {
				t.Run("status/"+c.name, func(t *testing.T) {
					assertRedactedStatus(t, ctx, d, c, counted, secrets)
				})
			}
			for _, q := range queriers {
				want := availability.ReasonUpgradeInProgress
				if q.admin {
					want = counted
				}
				for _, req := range redactionQueries(q.caller) {
					t.Run("query/"+q.name+"/"+req.Mode, func(t *testing.T) {
						assertUpgradeQueryRefusal(t, ctx, d, q, testkit.RefusalOp{Query: &req}, want, secrets)
					})
				}
				t.Run("query/"+q.name+"/cursor", func(t *testing.T) {
					for surface, cursor := range cursors[q.name] {
						op := testkit.RefusalOp{Query: &testkit.SurfaceRequest{Cursor: cursor}, Caller: q.caller}
						r := runRefusalOn(t, ctx, d, surface, op)
						assertUpgradeReason(t, surface+" query (cursor) "+q.name, r, want, q.admin, secrets)
					}
				})
			}
			if mode.name != "enforced" {
				return
			}
			item := d.ConversationItems(testkit.JSONLChannelOne)[0]
			for _, q := range queriers {
				// Annotate is admin only: a non-admin is refused
				// before the upgrade gate.
				want := core.RefusalAdminCallerRequired
				if q.admin {
					want = counted
				}
				for _, a := range []struct {
					name string
					ref  testkit.RefusalAnnotate
				}{
					{"internal ID", testkit.AnnotateByID(item)},
					{"external ID", testkit.AnnotateByExternalID(item)},
				} {
					t.Run("annotate/"+q.name+"/"+a.name, func(t *testing.T) {
						ref := a.ref
						results := map[string]testkit.RefusalResult{}
						for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
							r := runRefusalOn(t, ctx, d, surface, testkit.RefusalOp{Annotate: &ref, Caller: q.caller})
							assertNoRedactedLeak(t, surface+" annotate "+q.name, []byte(r.Text+r.Stdout), q.admin, secrets)
							results[surface] = r
						}
						if err := testkit.CheckRefusal(results, want); err != nil {
							t.Errorf("annotate by %s as %s: %v", a.name, q.name, err)
						}
					})
				}
			}
			t.Run("query/undeclared gets its caller refusal", func(t *testing.T) {
				op := testkit.RefusalOp{Query: &testkit.SurfaceRequest{Mode: string(testkit.MatrixModes[0])}}
				results := map[string]testkit.RefusalResult{}
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					r := runRefusalOn(t, ctx, d, surface, op)
					assertNoRedactedLeak(t, surface+" query undeclared", []byte(r.Text+r.Stdout), false, secrets)
					if strings.Contains(r.Text, availability.ReasonUpgradeInProgress) {
						t.Errorf("%s: an undeclared caller's refusal carries the upgrade text: %q", surface, r.Text)
					}
					results[surface] = r
				}
				if err := testkit.CheckRefusal(results, core.RefusalCallerIdentityMissing); err != nil {
					t.Errorf("undeclared query: %v", err)
				}
			})
		})
	}
}

// redactionQueries are a fresh query in every mode, declaring c.
func redactionQueries(c testkit.SurfaceCaller) []testkit.SurfaceRequest {
	var out []testkit.SurfaceRequest
	for _, m := range testkit.MatrixModes {
		req := testkit.SurfaceRequest{Mode: string(m), Caller: c}
		if m != testkit.MatrixModes[0] {
			req.Text = testkit.JSONLTokenChannelOne
		}
		out = append(out, req)
	}
	return out
}

// redactionCursors runs a one-result browse page as q on each surface
// and returns each page's cursor.
func redactionCursors(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, q redactionCaller) map[string]string {
	t.Helper()
	k := 1
	out := map[string]string{}
	for surface, o := range d.Query(t, ctx, testkit.SurfaceRequest{Mode: string(testkit.MatrixModes[0]), K: &k, Caller: q.caller}) {
		if o.Refused || o.Page == nil || o.Page.NextCursor == nil {
			t.Fatalf("%s browse page as %s before the upgrade: refused %v (%q), page %v; want a page with a cursor", surface, q.name, o.Refused, o.Text, o.Page)
		}
		out[surface] = *o.Page.NextCursor
	}
	return out
}

// runRefusalOn runs op on one surface: the one-shot CLI against the
// deployment's state directory, or MCP on its serve.
func runRefusalOn(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, op testkit.RefusalOp) testkit.RefusalResult {
	t.Helper()
	var (
		r   testkit.RefusalResult
		err error
	)
	if surface == testkit.StatusSurfaceCLI {
		r, err = testkit.RunCLIRefusal(ctx, d.CLI, op)
	} else {
		r, err = testkit.RunMCPRefusal(ctx, d.Serve, op)
	}
	if err != nil {
		t.Fatalf("%s %s: %v", surface, op, err)
	}
	return r
}

// refusalReasonLine is a refusal's reason line without the CLI prefix:
// the CLI's last stderr line (a disabled-mode warning line and the
// request_id line come before it), or the MCP text's first line (the
// request_id line follows it). The request_id differs per call, so only
// the reason line compares across surfaces.
func refusalReasonLine(r testkit.RefusalResult) string {
	if r.Surface == testkit.StatusSurfaceCLI {
		lines := strings.Split(r.Text, "\n")
		return strings.TrimPrefix(lines[len(lines)-1], testkit.CLIRefusalPrefix)
	}
	line, _, _ := strings.Cut(r.Text, "\n")
	return line
}

// assertUpgradeQueryRefusal runs op on both surfaces and requires each to
// refuse with want as its reason line, the same on both, with no payload
// and, for a non-admin, no seeded count anywhere.
func assertUpgradeQueryRefusal(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, q redactionCaller, op testkit.RefusalOp, want string, secrets []testkit.TestSecret) {
	t.Helper()
	lines := map[string]string{}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		r := runRefusalOn(t, ctx, d, surface, op)
		assertUpgradeReason(t, fmt.Sprintf("%s %s %s", surface, op, q.name), r, want, q.admin, secrets)
		lines[surface] = refusalReasonLine(r)
	}
	if lines[testkit.StatusSurfaceCLI] != lines[testkit.StatusSurfaceMCP] {
		t.Errorf("%s as %s: reason line differs by surface: cli %q, mcp %q", op, q.name, lines[testkit.StatusSurfaceCLI], lines[testkit.StatusSurfaceMCP])
	}
}

// assertUpgradeReason requires r to be a refusal with no payload whose
// reason line ends with want (the CLI's refusal wrapper may lead it), and
// scans the whole output for the seeded counts unless admin.
func assertUpgradeReason(t *testing.T, what string, r testkit.RefusalResult, want string, admin bool, secrets []testkit.TestSecret) {
	t.Helper()
	assertNoRedactedLeak(t, what, []byte(r.Text+r.Stdout), admin, secrets)
	if !r.Refused() || r.Payload {
		t.Errorf("%s: refused %v, payload %v (text %q); want a refusal and nothing else", what, r.Refused(), r.Payload, r.Text)
		return
	}
	if line := refusalReasonLine(r); !strings.HasSuffix(line, want) || (!admin && strings.HasSuffix(line, availability.FormatUpgradeReason(redactionProgress))) {
		t.Errorf("%s: reason line %q; want it to end with %q", what, line, want)
	}
}

// assertNoRedactedLeak fails when a non-admin output carries a seeded
// count in any rendered form outside redactionUnrelated; no output may
// carry a secret.
func assertNoRedactedLeak(t *testing.T, what string, out []byte, admin bool, secrets []testkit.TestSecret) {
	t.Helper()
	testkit.AssertNoSecrets(t, what, out, secrets...)
	if admin {
		return
	}
	scanned := out
	for _, re := range redactionUnrelated {
		scanned = re.ReplaceAll(scanned, []byte("#"))
	}
	for _, f := range redactionForbidden() {
		if strings.Contains(string(scanned), f) {
			t.Errorf("%s carries the seeded count in the form %q:\n%s", what, f, out)
		}
	}
}

// assertRedactedStatus reads c's status (CLI --json and table, MCP text),
// requires both surfaces to agree, and checks the upgrade object, the
// path reasons and the table line: counted for admin, bare and redacted
// for everyone else.
func assertRedactedStatus(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c redactionCaller, counted string, secrets []testkit.TestSecret) {
	t.Helper()
	// Check every sample for leaks, even a timeout sample that is reread.
	readRaw := func(what string, asJSON bool, read func() ([]byte, error)) []byte {
		out, err := rawStatusUntilProbesAnswer(t, ctx, asJSON, func() ([]byte, error) {
			raw, err := read()
			assertNoRedactedLeak(t, what+" "+c.name, raw, c.admin, secrets)
			return raw, err
		}, rawUpgradeBlockMissing)
		if err != nil {
			t.Fatalf("%s (%s): %v", what, c.name, err)
		}
		return out
	}
	cliJSON := readRaw("CLI status --json", true, func() ([]byte, error) {
		return testkit.RunCLIStatusOutputCaller(ctx, d.CLI, true, c.caller)
	})
	table := readRaw("CLI status table", false, func() ([]byte, error) {
		return testkit.RunCLIStatusOutputCaller(ctx, d.CLI, false, c.caller)
	})
	mcpText := readRaw("recall_status", true, func() ([]byte, error) {
		text, err := testkit.RunMCPStatusTextCaller(ctx, d.Serve, c.caller)
		return []byte(text), err
	})
	raw := map[string][]byte{testkit.StatusSurfaceCLI: cliJSON, testkit.StatusSurfaceMCP: mcpText}
	statuses := map[string]availability.Status{}
	for surface, b := range raw {
		assertNoRedactedLeak(t, surface+" status "+c.name, b, c.admin, secrets)
		var st availability.Status
		if err := json.Unmarshal(b, &st); err != nil {
			t.Fatalf("%s status (%s): decode: %v\n%s", surface, c.name, err, b)
		}
		statuses[surface] = st
	}
	assertNoRedactedLeak(t, "CLI status table "+c.name, table, c.admin, secrets)
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Errorf("status as %s: %v", c.name, err)
	}

	wantReason, wantUpKeys := availability.ReasonUpgradeInProgress, testkit.UpgradeProgressKeysRedacted
	wantLine := testkit.StatusTableUpgradeInProgress
	if c.admin {
		wantReason, wantUpKeys = counted, testkit.UpgradeProgressKeys
		wantLine = fmt.Sprintf(testkit.StatusTableUpgradeCountsFormat, redactionSeedDone, redactionSeedTotal)
	}
	assertJSONKeys(t, "CLI status --json ("+c.name+")", cliJSON, testkit.StatusFieldUpgrade, wantUpKeys)
	assertJSONKeys(t, "MCP status ("+c.name+")", mcpText, testkit.StatusFieldUpgrade, wantUpKeys)
	for surface, st := range statuses {
		u := st.Upgrade
		if u == nil || !u.InProgress || u.CountsWithheld == c.admin {
			t.Errorf("%s status (%s): upgrade %+v; want in progress, counts withheld %v", surface, c.name, u, !c.admin)
		} else if c.admin && (u.Done != redactionSeedDone || u.Total != redactionSeedTotal) {
			t.Errorf("%s status (%s): upgrade %d of %d; want the seeded %d of %d", surface, c.name, u.Done, u.Total, redactionSeedDone, redactionSeedTotal)
		}
		if st.Query.Reason != wantReason || st.Ingest.Reason != wantReason {
			t.Errorf("%s status (%s): reasons query %q, ingest %q; want %q", surface, c.name, st.Query.Reason, st.Ingest.Reason, wantReason)
		}
	}
	if countLines(string(table), wantLine) != 1 {
		t.Errorf("CLI status table (%s) lacks one %q line:\n%s", c.name, wantLine, table)
	}
}

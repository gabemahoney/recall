package acceptance

// Shared Topic query-log table: later operations and modes add success and
// reachable refusal rows here. Each surface call has one companion, each
// continuation a fresh row. Privacy, parity and logging invisibility share the
// same readers and scripts, keeping the row-content contract in one place.

import (
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func loggingDeployment(t *testing.T, on bool, caps *testkit.TopicsConfigFixture) *testkit.MatrixDeployment {
	t.Helper()
	vis := testkit.VisibilityWithMembershipMaxAge(24 * time.Hour)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: on, Visibility: &vis, TopicsConfig: caps})
	d.Start(t)
	return d
}

func loggingRows(t *testing.T, d *testkit.MatrixDeployment) []testkit.QueryLogEntry {
	t.Helper()
	rows, err := testkit.ReadQueryLogStateDir(topicStepCtx(t), d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	n, err := testkit.CountTopicQueryLogStateDir(topicStepCtx(t), d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	topics := 0
	for _, r := range rows {
		if r.Operation.Valid {
			topics++
		}
	}
	if n != topics {
		t.Fatalf("companion count=%d Topic entries=%d", n, topics)
	}
	return rows
}

func loggingParams(req testkit.TopicRequest) testkit.TopicLogParams {
	p := testkit.TopicLogParams{Key: req.Key, IntoKey: req.IntoKey, FromKey: req.FromKey}
	if req.Aliases != nil || req.AliasInput.Mode != testkit.TopicInputArgs {
		a := append([]string{}, req.Aliases...)
		a = append(a, req.AliasInput.Items...)
		p.Aliases = &a
	}
	return p
}

func loggingCount(r testkit.TopicRequest, res testkit.TopicResult) sql.NullInt64 {
	n := int64(0)
	switch r.Op {
	case testkit.TopicOpUsage:
		return sql.NullInt64{}
	case testkit.TopicOpAdd, testkit.TopicOpRemove:
		n = int64(len(r.Values) + len(r.Input.Items))
	case testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove:
		n = int64(len(r.Aliases) + len(r.AliasInput.Items))
	case testkit.TopicOpGet:
		n = int64(len(res.Get.Results))
	case testkit.TopicOpList:
		n = int64(len(res.List.Results))
	case testkit.TopicOpOwners:
		n = int64(len(res.Owners.Results))
	case testkit.TopicOpSearch:
		n = int64(len(res.Search.Results))
	}
	if res.Rejected() {
		n = 0
	}
	return sql.NullInt64{Int64: n, Valid: true}
}

func loggingCheck(t *testing.T, r testkit.TopicRequest, res testkit.TopicResult, e testkit.QueryLogEntry, empty bool, k int64, start, end time.Time) {
	t.Helper()
	op, err := testkit.TopicOperationFor(r.Op)
	if err != nil {
		t.Fatal(err)
	}
	if !e.Operation.Valid || e.Operation.String != strings.TrimPrefix(op.Tool, "recall_") {
		t.Error("operation differs from surface name table")
	}
	if !testkit.WellFormedRequestID(e.RequestID) || e.Timestamp < start.Unix() || e.Timestamp > end.Unix() || !e.LatencyMS.Valid || e.LatencyMS.Int64 < 0 {
		t.Error("invalid request id, timestamp or latency")
	}
	if strings.Contains(string(res.Output)+res.ErrorText, e.RequestID) {
		t.Error("internal log request id appeared in response")
	}
	if e.Surface != core.Surface(res.Surface) {
		t.Errorf("surface=%s want=%s", e.Surface, res.Surface)
	}
	want := loggingParams(r)
	if empty {
		want = testkit.TopicLogParams{}
	}
	if got := testkit.DecodeTopicLogParams(t, e); !reflect.DeepEqual(got, want) {
		t.Errorf("submitted parameter presence or bytes changed")
	}
	if e.TopicParamsJSON.String != testkit.EncodeTopicLogParams(t, want) {
		t.Error("parameter JSON order or encoding differs")
	}
	if e.FiltersJSON.Valid || e.HalfLifeDays.Valid {
		t.Error("unrelated message columns are not NULL")
	}
	intent := sql.NullString{}
	if r.Intent != nil && strings.TrimSpace(*r.Intent) != "" {
		intent = sql.NullString{String: strings.TrimSpace(*r.Intent), Valid: true}
	}
	if e.Intent != intent {
		t.Error("intent differs")
	}
	paged := r.Op == testkit.TopicOpGet || r.Op == testkit.TopicOpList || r.Op == testkit.TopicOpOwners || r.Op == testkit.TopicOpSearch
	if e.K.Valid != (paged && k >= 0) || paged && k >= 0 && e.K.Int64 != k {
		t.Errorf("k=%+v want=%d paged=%v", e.K, k, paged)
	}
	hasMore, _ := res.TopicPageMeta()
	if e.HasMore.Valid != paged || e.HasMore.Bool != hasMore {
		t.Error("has_more differs")
	}
	text, mode := sql.NullString{}, sql.NullString{}
	if r.Op == testkit.TopicOpSearch {
		if r.Cursor == nil && r.Text != nil {
			text = sql.NullString{String: *r.Text, Valid: true}
		}
		m := core.TopicSearchDefaultMode
		if r.Mode != nil {
			m = *r.Mode
		}
		if r.Cursor != nil && !res.Rejected() {
			cursor, err := core.DecodeTopicSearchCursor(*r.Cursor)
			if err != nil {
				t.Fatal(err)
			}
			m = cursor.Mode
		}
		mode = sql.NullString{String: m, Valid: true}
	}
	if e.Text != text || e.Mode != mode {
		t.Error("search text or mode differs")
	}
	if res.Rejected() {
		actual, rejected, _, err := testkit.TopicCanonical(res)
		if err != nil || !rejected || !e.Refused || !e.RefusalReason.Valid || e.RefusalReason.String != actual {
			t.Error("refusal reason differs from actual surface error")
		}
		if e.ResultCount != (sql.NullInt64{Valid: true}) || e.HasMore.Bool {
			t.Error("refusal counts differ")
		}
	} else {
		if e.Refused || e.RefusalReason.Valid || e.ResultCount != loggingCount(r, res) {
			t.Errorf("success count=%+v want=%+v", e.ResultCount, loggingCount(r, res))
		}
	}
}

func loggingComparable(e testkit.QueryLogEntry) testkit.QueryLogEntry {
	e.ID, e.RequestID, e.Timestamp, e.LatencyMS, e.Surface = 0, "", 0, sql.NullInt64{}, ""
	return e
}

func loggingSweep(t *testing.T, d *testkit.MatrixDeployment, markers map[string][]string, stderr []string) {
	t.Helper()
	rows := loggingRows(t, d)
	if len(rows) == 0 {
		t.Fatal("privacy sweep has no rows")
	}
	if _, values := markers["value"]; values {
		success, refused := false, false
		for _, e := range rows {
			if e.Refused {
				refused = true
			} else {
				success = true
			}
		}
		if !success || !refused {
			t.Fatal("value/owner privacy sweep needs both success and refusal rows")
		}
	}
	sweep := func(where string, v any) {
		b := fmt.Sprint(v)
		for kind, values := range markers {
			for _, m := range values {
				if m != "" && strings.Contains(b, m) {
					t.Errorf("%s leaked %s marker", where, kind)
				}
			}
		}
	}
	for _, e := range rows {
		v := reflect.ValueOf(e)
		for i := 0; i < v.NumField(); i++ {
			sweep("query_log/companion column "+v.Type().Field(i).Name, v.Field(i).Interface())
		}
		rr, err := testkit.ReadQueryResultsStateDir(topicStepCtx(t), d.StateDir, e.ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rr {
			sweep("query_results", r)
		}
	}
	inv, err := testkit.ReadInvocationLogStateDir(topicStepCtx(t), d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range inv {
		sweep("invocation_log", r)
	}
	for _, s := range stderr {
		sweep("CLI stderr", s)
	}
	sweep("serve diagnostics", d.Serve.Output.String())
}

func TestTopicsLogging_SuccessParityAndPrivacy(t *testing.T) {
	t.Parallel()
	for _, admin := range []bool{false, true} {
		t.Run(map[bool]string{false: "owner", true: "admin"}[admin], func(t *testing.T) {
			valueMarker := testkit.TopicLogMarker(t)
			value := testkit.TopicSearchWordA + " " + valueMarker
			owner := testkit.NewWeakSecret(t, testkit.WeakSecretPosterID).Reveal()
			cli, mcp := loggingDeployment(t, true, nil), loggingDeployment(t, true, nil)
			script := testkit.TopicLoggingSuccessScript(value, admin)
			var embeddingRows []testkit.TopicRequest
			for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				for _, key := range []*string{nil, testkit.TopicKeyArg(testkit.TopicKeyPlaceholder)} {
					r := tsInMode(testkit.TopicSearchWordA, testkit.TopicModeArg(mode))
					r.Key = key
					embeddingRows = append(embeddingRows, r)
				}
			}
			script = append(script[:8], append(embeddingRows, script[8:]...)...)
			seen := map[string]bool{}
			var stderr []string
			for i, r := range script {
				if admin && r.Op != testkit.TopicOpOwners {
					r.Owner = testkit.TopicOwnerArg(owner)
				}
				t.Run(fmt.Sprintf("%02d_%s", i, r.Op), func(t *testing.T) {
					ctx := t.Context()
					if i == 8 {
						target := testkit.RosterBotFresh.Poster
						if admin {
							target = owner
						}
						for _, d := range []*testkit.MatrixDeployment{cli, mcp} {
							if d.Serve == nil {
								testkit.SeedTopicVectorsStateDir(t, d.StateDir, target, testkit.TopicSemanticEmbedder(t), nil)
							} else {
								testkit.WaitTopicEmbedded(t, d.StateDir)
								// The alias add also queues key-change re-embedding;
								// both deployments must settle before comparing scores.
								testkit.WaitTopicAwaitingDrained(t, d.Serve, d.Admin())
							}
						}
					}
					start := time.Now()
					ca, ma := cli.Caller(testkit.RosterBotFresh), mcp.Caller(testkit.RosterBotFresh)
					if admin {
						ca, ma = cli.Admin(), mcp.Admin()
					}
					cb, mb := len(loggingRows(t, cli)), len(loggingRows(t, mcp))
					cr, err := testkit.RunCLITopic(ctx, cli.CLI, r, ca)
					if err != nil {
						t.Fatal(err)
					}
					mr, err := testkit.RunMCPTopic(ctx, mcp.Serve, r, ma)
					if err != nil {
						t.Fatal(err)
					}
					end := time.Now()
					if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: cr, testkit.StatusSurfaceMCP: mr}); err != nil {
						t.Fatal(err)
					}
					if cr.Rejected() || mr.Rejected() {
						t.Fatalf("success script refused: %s", cr.ErrorText)
					}
					crows, mrows := loggingRows(t, cli), loggingRows(t, mcp)
					if len(crows) != cb+1 || len(mrows) != mb+1 {
						t.Fatal("call did not insert exactly one pair")
					}
					ce, me := crows[cb], mrows[mb]
					loggingCheck(t, r, cr, ce, false, core.DefaultK, start, end)
					loggingCheck(t, r, mr, me, false, core.DefaultK, start, end)
					if loggingComparable(ce) != loggingComparable(me) {
						t.Error("CLI/MCP logged different columns")
					}
					for _, e := range []testkit.QueryLogEntry{ce, me} {
						if seen[e.RequestID] {
							t.Error("reused request id")
						}
						seen[e.RequestID] = true
					}
					stderr = append(stderr, cr.ErrorText)
				})
			}
			for _, d := range []*testkit.MatrixDeployment{cli, mcp} {
				s, err := store.Open(d.StateDir)
				if err != nil {
					t.Fatal(err)
				}
				n, err := testkit.CountQueryResults(topicStepCtx(t), s)
				s.Close()
				if err != nil || n != 0 {
					t.Fatalf("Topic wrote results: %d %v", n, err)
				}
				refused := testkit.TopicRequest{Op: testkit.TopicOpUsage, Owner: testkit.TopicOwnerArg(owner)}
				for _, res := range d.Topic(t, t.Context(), refused, d.Caller(testkit.RosterBotFresh)) {
					if !res.Rejected() {
						t.Fatal("privacy refusal control accepted")
					}
					stderr = append(stderr, res.ErrorText)
				}
				loggingSweep(t, d, map[string][]string{"value": {valueMarker}, "owner": {owner}}, stderr)
			}
		})
	}
}

func TestTopicsLogging_RefusalTable(t *testing.T) {
	t.Parallel()
	d := loggingDeployment(t, true, nil)
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()
	run := func(t *testing.T, r testkit.TopicRequest, c testkit.SurfaceCaller, tier core.TopicTier, empty bool, want string) {
		loggingRefusalPair(t, d, r, c, tier, empty, want)
	}
	for _, op := range testkit.TopicOperations {
		t.Run(string(op.Op)+"/tier4", func(t *testing.T) {
			r := testkit.TopicLoggingBaseRequest(op.Op)
			r.Owner = testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
			if op.Op == testkit.TopicOpOwners {
				r.Owner = nil
			}
			run(t, r, bot, core.TopicTierAdmin, false, core.ErrTopicAdminCallerRequired.Error())
		})
		if op.Op != testkit.TopicOpOwners {
			t.Run(string(op.Op)+"/adminWithoutOwner", func(t *testing.T) {
				run(t, testkit.TopicLoggingBaseRequest(op.Op), admin, core.TopicTierAdmin, false, core.ErrTopicOwnerRequired.Error())
			})
		}
		t.Run(string(op.Op)+"/tier5", func(t *testing.T) {
			r := testkit.TopicLoggingBaseRequest(op.Op)
			r.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
			want := core.ErrTopicOwnerMalformed.Error()
			if op.Op == testkit.TopicOpOwners {
				r.Owner = nil
				r.K = testkit.TopicKArg(0)
				want = core.TopicKTooSmallError(0).Error()
			}
			run(t, r, admin, core.TopicTierValidation, false, want)
		})
	}
	for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
		for _, tier := range []core.TopicTier{core.TopicTierAdmin, core.TopicTierValidation, core.TopicTierLimit} {
			t.Run(string(op)+"/oversized/"+fmt.Sprint(tier), func(t *testing.T) {
				r := testkit.TopicAliasReq(op, testkit.TopicKeyPlaceholder)
				lim := testkit.TopicAliasCallLimitCases()
				r.AliasInput = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: lim.Over}
				want := core.TopicAliasesOverCallLimitError(lim.OverTotal).Error()
				if tier == core.TopicTierAdmin {
					r.Owner = testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
					want = core.ErrTopicAdminCallerRequired.Error()
				}
				if tier == core.TopicTierValidation {
					r.Key = testkit.TopicKeyArg("")
					want = core.ErrTopicKeyEmpty.Error()
				}
				run(t, r, bot, tier, true, want)
			})
		}
	}
	for _, op := range []testkit.TopicOp{testkit.TopicOpAdd, testkit.TopicOpRemove} {
		t.Run(string(op)+"/perCall", func(t *testing.T) {
			r := testkit.TopicLoggingBaseRequest(op)
			lim := testkit.TopicAddCallLimitCases()
			r.Values = nil
			r.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin}
			for _, v := range lim.OverByOne {
				r.Input.Items = append(r.Input.Items, string(v))
			}
			run(t, r, bot, core.TopicTierLimit, true, core.TopicValuesOverCallLimitError(lim.OverByOneTotal).Error())
		})
	}
	embedderDown := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
	tei := testkit.StartFakeTEIServer(t)
	testkit.WithConfigModel(t, embedderDown.StateDir, tei.ModelID())
	testkit.WithActiveModelInDB(t, embedderDown.StateDir, tei.ModelID())
	embedderDown.SetEnv(t, config.EmbedderEnvVar+"="+config.EmbedderTierTEI, config.TEIEndpointEnvVar+"="+tei.URL)
	embedderDown.Start(t)
	tei.SetHealthy(false)
	tei.SetEmbedOutage(true)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		t.Run("search/embedderDown/"+mode, func(t *testing.T) {
			r := testkit.TopicLoggingBaseRequest(testkit.TopicOpSearch)
			r.Mode = testkit.TopicModeArg(mode)
			loggingRefusalPair(t, embedderDown, r, kvBot(embedderDown), core.TopicTierEmbedder, false, core.ErrTopicEmbedderUnavailable.Error())
		})
	}
	for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch} {
		t.Run(string(op)+"/invalidCursor", func(t *testing.T) {
			r := testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(testkit.TopicLogMarker(t))}
			caller := bot
			if op == testkit.TopicOpOwners {
				caller = admin
			}
			run(t, r, caller, core.TopicTierValidation, false, core.ErrTopicCursorInvalid.Error())
		})
	}
	for _, c := range testkit.TopicSearchBadModes {
		t.Run("search/badMode/"+c.Name, func(t *testing.T) {
			r := testkit.TopicLoggingBaseRequest(testkit.TopicOpSearch)
			r.Mode = testkit.TopicModeArg(c.Mode)
			run(t, r, bot, core.TopicTierValidation, false, c.Want)
		})
	}
	// Mutations produce real tier8 conflicts and last-key refusals.
	for _, key := range []string{testkit.TopicKeyPlaceholder, testkit.TopicAliasWombat} {
		r := testkit.TopicLoggingBaseRequest(testkit.TopicOpAdd)
		r.Key = testkit.TopicKeyArg(key)
		if d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, r, bot).Rejected() {
			t.Fatal("conflict seed refused")
		}
	}
	t.Run("aliasAdd/tier8", func(t *testing.T) {
		run(t, testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicKeyPlaceholder, testkit.TopicAliasWombat), bot, core.TopicTierConflict, false, core.TopicAliasConflictError(0).Error())
	})
	t.Run("aliasRemove/tier8", func(t *testing.T) {
		run(t, testkit.TopicAliasReq(testkit.TopicOpAliasRemove, testkit.TopicKeyPlaceholder, testkit.TopicKeyPlaceholder), bot, core.TopicTierConflict, false, core.ErrTopicAliasesLastKey.Error())
	})
}

func TestTopicsLogging_Continuations(t *testing.T) {
	t.Parallel()
	for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch} {
		for _, admin := range []bool{false, true} {
			if op == testkit.TopicOpOwners && !admin {
				continue
			}
			t.Run(string(op)+"/"+map[bool]string{false: "owner", true: "admin"}[admin], func(t *testing.T) {
				d := loggingDeployment(t, true, nil)
				bot := d.Caller(testkit.RosterBotFresh)
				seeds := testkit.TopicReadValueSeeds(testkit.TopicKeyPlaceholder, testkit.TopicReadChainSize())
				if op == testkit.TopicOpList {
					seeds = testkit.TopicReadTopicSeeds(testkit.TopicReadChainSize())
				}
				if op == testkit.TopicOpSearch {
					seeds = testkit.TopicSearchOverBudgetSeeds(testkit.TopicKeyPlaceholder)
				}
				if op == testkit.TopicOpOwners {
					for _, set := range testkit.TopicReadOwnerSets(testkit.TopicReadChainSize()) {
						for _, seed := range set.Seeds {
							r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Owner: testkit.TopicOwnerArg(set.Owner), Key: testkit.TopicKeyArg(seed.Key)}
							for _, v := range seed.Values {
								r.Values = append(r.Values, string(v))
							}
							if d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, r, d.Admin()).Rejected() {
								t.Fatal("owner chain seed refused")
							}
						}
					}
				} else {
					for _, seed := range seeds {
						r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(seed.Key)}
						for _, v := range seed.Values {
							r.Values = append(r.Values, string(v))
						}
						if d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, r, bot).Rejected() {
							t.Fatal("chain seed refused")
						}
					}
				}
				caller := bot
				if admin {
					caller = d.Admin()
				}
				req := testkit.TopicLoggingBaseRequest(op)
				k, budget := testkit.TopicReadBudget()
				req.K = testkit.TopicKArg(k)
				req.MaxTotal = testkit.TopicMaxTotalArg(budget)
				if admin && op != testkit.TopicOpOwners {
					req.Owner = testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
				}
				if op == testkit.TopicOpSearch {
					req.Text = testkit.TopicTextArg(testkit.TopicSearchWordE)
				}
				seen := map[string]bool{}
				var cursors []string
				bySurface := map[string][]testkit.TopicResult{}
				for _, surface := range amSurfaces {
					before := len(loggingRows(t, d))
					start := time.Now()
					pages := d.TopicPages(t, t.Context(), req, caller, testkit.TopicReadChainSize(), surface)
					end := time.Now()
					rows := loggingRows(t, d)
					if len(rows) != before+len(pages) {
						t.Fatal("pages did not each write a fresh pair")
					}
					bySurface[surface] = pages
					for i, res := range pages {
						r := req
						if i > 0 {
							r = testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(pages[i-1].NextCursor())}
						}
						e := rows[before+i]
						loggingCheck(t, r, res, e, false, k, start, end)
						if seen[e.RequestID] {
							t.Error("chain reused request id")
						}
						seen[e.RequestID] = true
						if cursor := res.NextCursor(); cursor != "" {
							cursors = append(cursors, cursor)
						}
					}
				}
				cliPages, mcpPages := bySurface[testkit.StatusSurfaceCLI], bySurface[testkit.StatusSurfaceMCP]
				if len(cliPages) != len(mcpPages) {
					t.Fatal("surface chains have different page counts")
				}
				for i := range cliPages {
					if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: cliPages[i], testkit.StatusSurfaceMCP: mcpPages[i]}); err != nil {
						t.Fatal(err)
					}
				}
				if len(cursors) == 0 {
					t.Fatal("continuation sweep is vacuous")
				}
				if admin {
					req := testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(cursors[0])}
					loggingRefusalPair(t, d, req, bot, core.TopicTierAdmin, false, core.ErrTopicAdminCallerRequired.Error())
				}
				loggingSweep(t, d, map[string][]string{"cursor": cursors}, nil)
			})
		}
	}
}

func TestTopicsLogging_NoRowsAndInvisible(t *testing.T) {
	t.Parallel()
	on, off := loggingDeployment(t, true, nil), loggingDeployment(t, false, nil)
	for _, admin := range []bool{false, true} {
		for _, r := range testkit.TopicLoggingSuccessScript(testkit.TopicAddValueFirst, admin) {
			a, b := on.Caller(testkit.RosterBotFresh), off.Caller(testkit.RosterBotFresh)
			if admin {
				a, b = on.Admin(), off.Admin()
			}
			for _, surface := range amSurfaces {
				x := on.TopicOn(t, t.Context(), surface, r, a)
				y := off.TopicOn(t, t.Context(), surface, r, b)
				if !slices.Equal(x.Output, y.Output) || x.ErrorText != y.ErrorText || x.ExitCode != y.ExitCode || x.IsError != y.IsError {
					t.Fatalf("%s %s logging changed response", r.Op, surface)
				}
			}
		}
	}
	// The owners operation's owner caller is refused too, with the switch off.
	off.Topic(t, t.Context(), testkit.TopicRequest{Op: testkit.TopicOpOwners}, off.Caller(testkit.RosterBotFresh))
	if len(loggingRows(t, off)) != 0 {
		t.Fatal("log-off deployment wrote Topic rows")
	}
	ctx := t.Context()
	before := len(loggingRows(t, on))
	invBefore := invocationRows(t, topicStepCtx(t), on.StateDir)
	r := testkit.TopicRequest{Op: testkit.TopicOpUsage, Key: testkit.TopicKeyArg(testkit.TopicKeyPlaceholder)}
	cli, err := testkit.RunCLITopic(ctx, on.CLI, r, on.Caller(testkit.RosterBotFresh))
	if err != nil {
		t.Fatal(err)
	}
	mcp, err := testkit.RunMCPTopicRaw(ctx, on.Serve, testkit.TopicOpUsage, testkit.TopicRawArgsUnknownProperty(testkit.TopicLogMarker(t), testkit.TopicLogMarker(t)), on.Caller(testkit.RosterBotFresh))
	if err != nil {
		t.Fatal(err)
	}
	if !cli.Rejected() || !mcp.Rejected() {
		t.Fatal("tier1 fixture accepted")
	}
	if len(loggingRows(t, on)) != before || invocationRows(t, topicStepCtx(t), on.StateDir) != invBefore+2 {
		t.Fatal("tier1 wrote query rows or missed invocation rows")
	}
}

func TestTopicsLogging_MessageRowsStayDistinct(t *testing.T) {
	t.Parallel()
	d := loggingDeployment(t, true, nil)
	ctx := t.Context()
	before := len(loggingRows(t, d))
	q := testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), K: ptr(1), Caller: d.Admin()}
	fresh := d.Query(t, ctx, q)
	rows := loggingRows(t, d)
	if len(rows) != before+2 {
		t.Fatal("fresh message queries did not write two rows")
	}
	for _, r := range rows[before:] {
		if r.Operation.Valid || r.TopicParamsJSON.Valid {
			t.Fatal("message row has Topic companion")
		}
	}
	origin := map[string]testkit.QueryLogEntry{}
	for _, r := range rows[before:] {
		origin[string(r.Surface)] = r
	}
	// Topic calls interleaved between the message origin and its continuation.
	for _, op := range []testkit.TopicOp{testkit.TopicOpUsage, testkit.TopicOpGet, testkit.TopicOpSearch} {
		d.Topic(t, ctx, testkit.TopicLoggingBaseRequest(op), d.Caller(testkit.RosterBotFresh))
	}
	for _, surface := range amSurfaces {
		o := fresh[surface]
		if o.Page == nil || o.Page.NextCursor == nil || *o.Page.NextCursor == "" {
			t.Fatal("message continuation fixture is vacuous")
		}
		req := testkit.SurfaceRequest{Cursor: *o.Page.NextCursor, Caller: d.Admin()}
		if surface == testkit.StatusSurfaceCLI {
			d.QueryCLI(t, ctx, req)
		} else {
			d.QueryMCP(t, ctx, req)
		}
	}
	rows = loggingRows(t, d)
	if len(rows) != before+8 {
		t.Fatal("message continuations created new log rows")
	}
	for _, surface := range amSurfaces {
		old := origin[surface]
		found := false
		for _, r := range rows {
			if r.RequestID == old.RequestID {
				found = true
				if r.Operation.Valid || r.ResultCount.Int64 <= old.ResultCount.Int64 {
					t.Fatal("message continuation did not update its own origin")
				}
			}
		}
		if !found {
			t.Fatal("message origin disappeared")
		}
	}
	// A fresh caller refusal is a message row as well.
	q.Caller = d.WrongSecret()
	d.Query(t, ctx, q)
	rows = loggingRows(t, d)
	topics := 0
	for _, r := range rows {
		if r.Operation.Valid {
			topics++
		} else if r.TopicParamsJSON.Valid {
			t.Fatal("message row has companion params")
		}
	}
	n, err := testkit.CountTopicQueryLogStateDir(topicStepCtx(t), d.StateDir)
	if err != nil || n != 6 || topics != 6 {
		t.Fatalf("Topic companions=%d rows=%d err=%v", n, topics, err)
	}
}

func TestTopicsLogging_EncodingAndPresence(t *testing.T) {
	t.Parallel()
	d := loggingDeployment(t, true, nil)
	bot := d.Caller(testkit.RosterBotFresh)
	for _, key := range []string{testkit.TopicMarkupKey, testkit.TopicKeyAccented, testkit.TopicAliasPadded, ""} {
		r := testkit.TopicLoggingBaseRequest(testkit.TopicOpGet)
		r.Key = testkit.TopicKeyArg(key)
		before := len(loggingRows(t, d))
		d.Topic(t, t.Context(), r, bot)
		rows := loggingRows(t, d)
		for _, e := range rows[before:] {
			if p := testkit.DecodeTopicLogParams(t, e); p.Key == nil || *p.Key != key {
				t.Error("written key bytes or presence changed")
			}
			if strings.Contains(e.TopicParamsJSON.String, `\u003c`) || strings.Contains(e.TopicParamsJSON.String, `\u003e`) || strings.Contains(e.TopicParamsJSON.String, `\u0026`) {
				t.Error("HTML escaped log parameters")
			}
		}
	}
	for _, aliases := range [][]string{nil, {}, {testkit.TopicMarkupKey}} {
		r := testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicKeyPlaceholder, aliases...)
		// CLI positional syntax cannot distinguish an absent list from [];
		// explicit empty presence is verified through MCP and direct core.
		before := len(loggingRows(t, d))
		res, err := testkit.RunMCPTopic(t.Context(), d.Serve, r, bot)
		if err != nil {
			t.Fatal(err)
		}
		rows := loggingRows(t, d)
		if len(rows) != before+1 {
			t.Fatal("alias presence call did not log")
		}
		p := testkit.DecodeTopicLogParams(t, rows[before])
		if (p.Aliases == nil) != (aliases == nil) {
			t.Error("alias list presence changed")
		}
		if aliases != nil && !slices.Equal(*p.Aliases, aliases) {
			t.Error("submitted alias bytes changed")
		}
		_ = res
	}
	for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
		for _, c := range testkit.TopicRawAliasCases(op) {
			t.Run(string(op)+"/"+c.Name, func(t *testing.T) {
				before := len(loggingRows(t, d))
				cr, err := testkit.RunCLITopic(t.Context(), d.CLI, c.CLI, bot)
				if err != nil {
					t.Fatal(err)
				}
				mr, err := testkit.RunMCPTopicRaw(t.Context(), d.Serve, op, c.Args, bot)
				if err != nil {
					t.Fatal(err)
				}
				if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: cr, testkit.StatusSurfaceMCP: mr}); err != nil {
					t.Fatal(err)
				}
				rows := loggingRows(t, d)
				if len(rows) != before+2 {
					t.Fatal("invalid alias refusal did not log twice")
				}
				for _, e := range rows[before:] {
					if e.TopicParamsJSON.String != testkit.EncodeTopicLogParams(t, loggingParams(c.CLI)) || !e.Refused || e.RefusalReason.String != c.WantText {
						t.Error("alias log encoding or actual refusal changed")
					}
				}
				if loggingComparable(rows[before]) != loggingComparable(rows[before+1]) {
					t.Error("invalid alias logging differs across surfaces")
				}
			})
		}
	}
	// Raw MCP preserves invalid bytes until core validation; only logging repairs.
	cases := testkit.TopicRawDeleteCases()
	cliReqs := testkit.TopicRawDeleteCLIRequests()
	for _, c := range cases {
		r := cliReqs[c.Name]
		if r.Key == nil || strings.ToValidUTF8(*r.Key, "") == *r.Key {
			continue
		}
		t.Run(c.Name, func(t *testing.T) {
			before := len(loggingRows(t, d))
			cr, err := testkit.RunCLITopic(t.Context(), d.CLI, r, bot)
			if err != nil {
				t.Fatal(err)
			}
			mr, err := testkit.RunMCPTopicRaw(t.Context(), d.Serve, testkit.TopicOpDelete, c.Args, bot)
			if err != nil {
				t.Fatal(err)
			}
			if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: cr, testkit.StatusSurfaceMCP: mr}); err != nil {
				t.Fatal(err)
			}
			rows := loggingRows(t, d)
			if len(rows) != before+2 {
				t.Fatal("invalid UTF8 refusal did not log twice")
			}
			for _, e := range rows[before:] {
				if e.TopicParamsJSON.String != testkit.EncodeTopicLogParams(t, loggingParams(r)) {
					t.Error("invalid UTF8 log bytes differ from standard JSON replacement")
				}
				p := testkit.DecodeTopicLogParams(t, e)
				if p.Key == nil || *p.Key == *r.Key || !strings.ContainsRune(*p.Key, '\ufffd') {
					t.Error("invalid UTF8 log replacement missing")
				}
				if e.RefusalReason.String != core.ErrTopicKeyInvalidUTF8.Error() {
					t.Error("log replacement changed actual error")
				}
			}
			if loggingComparable(rows[before]) != loggingComparable(rows[before+1]) {
				t.Error("invalid UTF8 logging differs across surfaces")
			}
		})
	}
}

func loggingRefusalPair(t *testing.T, d *testkit.MatrixDeployment, r testkit.TopicRequest, c testkit.SurfaceCaller, tier core.TopicTier, empty bool, want string) {
	t.Helper()
	ctx := t.Context()
	before := len(loggingRows(t, d))
	start := time.Now()
	results := d.Topic(t, ctx, r, c)
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Fatal(err)
	}
	end := time.Now()
	rows := loggingRows(t, d)
	if len(rows) != before+2 {
		t.Fatalf("refusal inserted %d rows, want 2", len(rows)-before)
	}
	for _, surface := range amSurfaces {
		res := results[surface]
		actual, rejected, _, err := testkit.TopicCanonical(res)
		if err != nil || !rejected || actual != want {
			t.Fatalf("%s tier%d: actual refusal differs: %s", surface, tier, actual)
		}
		row := rows[before]
		if string(row.Surface) != surface {
			row = rows[before+1]
		}
		k := int64(core.DefaultK)
		if r.Cursor != nil && r.K == nil {
			k = -1
		}
		if r.K != nil {
			k = *r.K
		}
		loggingCheck(t, r, res, row, empty, k, start, end)
	}
	if loggingComparable(rows[before]) != loggingComparable(rows[before+1]) {
		t.Error("refused rows differ across surfaces")
	}

}

func loggingSeed(t *testing.T, d *testkit.MatrixDeployment, seeds []testkit.TopicCoreSeed) {
	t.Helper()
	for _, seed := range seeds {
		r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(seed.Key), Values: testkit.TopicItemStrings(seed.Values)}
		if res := d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, r, d.Caller(testkit.RosterBotFresh)); res.Rejected() {
			t.Fatal("logging scenario seed refused")
		}
	}
}

func TestTopicsLogging_BoundsAndCaps(t *testing.T) {
	t.Parallel()
	for _, c := range testkit.TopicAddCapCases() {
		t.Run("add/"+c.Name, func(t *testing.T) {
			f := testkit.TopicsConfigOfCaps(c.Caps)
			d := loggingDeployment(t, true, &f)
			loggingSeed(t, d, c.Fill)
			r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(c.Last.Key), Values: testkit.TopicItemStrings(c.Last.Values)}
			loggingRefusalPair(t, d, r, d.Caller(testkit.RosterBotFresh), c.Want.Tier(), false, c.Want.Error())
		})
	}
	t.Run("add/embeddingBound", func(t *testing.T) {
		sc := testkit.TopicAddBypassScenario()
		f := testkit.TopicsConfigOfCaps(sc.CreateCaps)
		d := loggingDeployment(t, true, &f)
		loggingSeed(t, d, []testkit.TopicCoreSeed{{Key: sc.Key, Values: [][]byte{testkit.TopicAddValueOfSize(0, sc.FirstSize)}}})
		d.Stop(t)
		testkit.TopicsConfigOfCaps(sc.AddCaps).Write(t, d.StateDir)
		d.Start(t)
		r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(sc.Key), Values: []string{string(testkit.TopicAddValueOfSize(1, sc.RefusedSize))}}
		loggingRefusalPair(t, d, r, d.Caller(testkit.RosterBotFresh), core.TopicTierLimit, false, core.TopicValueBoundError(0, sc.RefusedBound).Error())
	})
	for _, c := range testkit.TopicAliasRefusals(testkit.TopicStoreKeys[0].Written, core.TopicPerCallItemLimit-2) {
		t.Run("aliasAdd/"+c.Name, func(t *testing.T) {
			f := testkit.TopicsConfigOfCaps(c.Caps)
			d := loggingDeployment(t, true, &f)
			// Seed under ordinary caps first; these scenarios intentionally lower a
			// cap below already stored usage. Serve reads caps on its next start.
			d.Stop(t)
			s, err := store.Open(d.StateDir)
			if err != nil {
				t.Fatal(err)
			}
			testkit.RecordTopicTx(t, s)
			dep, err := core.ResolveTopicDeploymentStateDir(topicStepCtx(t), d.StateDir)
			if err != nil {
				t.Fatal(err)
			}
			dep.AdminSecret = config.ClassifyAdminSecret(d.Secrets.AdminSecret.Reveal())
			for _, key := range []string{testkit.TopicStoreKeys[0].Written, testkit.TopicAliasWombat} {
				req := testkit.CoreTopicAddRequest(core.DeclareCaller(d.Secrets.AdminSecret.Reveal()), key, []byte(testkit.TopicAliasValue))
				req.Owner, req.OwnerSupplied = testkit.RosterBotFresh.Poster, true
				if _, err := core.TopicAdd(topicStepCtx(t), s, req, core.WithTopicDeployment(dep), core.WithTopicQueryLogging(false)); err != nil {
					t.Fatal(err)
				}
			}
			usage, err := s.TopicUsage(topicStepCtx(t), testkit.RosterBotFresh.Poster)
			if err != nil {
				t.Fatal(err)
			}
			s.Close()
			d.Start(t)
			r := testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicStoreKeys[0].Written, c.Items...)
			want := c.Want(usage.BytesUsed)
			loggingRefusalPair(t, d, r, d.Caller(testkit.RosterBotFresh), want.Tier(), false, want.Error())
		})
	}
	t.Run("merge/embeddingBound", func(t *testing.T) {
		d := loggingDeployment(t, true, nil)
		sc := testkit.TopicMergeBoundScenario(false)
		bot := d.Caller(testkit.RosterBotFresh)
		for _, keys := range [][]string{sc.IntoKeys, sc.FromKeys} {
			r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(keys[0]), Values: []string{string(sc.Value)}}
			if d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, r, bot).Rejected() {
				t.Fatal("merge bound value seed refused")
			}
			if d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[0], keys[1:]...), bot).Rejected() {
				t.Fatal("merge bound alias seed refused")
			}
		}
		loggingRefusalPair(t, d, testkit.TopicMergeReq(sc.IntoKeys[0], sc.FromKeys[0]), bot, core.TopicTierLimit, false, core.TopicMergeBoundError(sc.Size).Error())
	})
}

func TestTopicsLogging_EmbeddingFailuresAndPrivacy(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
	testkit.WithConfigModel(t, d.StateDir, tei.ModelID())
	testkit.WithActiveModelInDB(t, d.StateDir, tei.ModelID())
	d.SetEnv(t, config.EmbedderEnvVar+"="+config.EmbedderTierTEI, config.TEIEndpointEnvVar+"="+tei.URL)
	d.Start(t)
	query := testkit.TopicLogMarker(t)
	for _, state := range []string{"whole input rejected", "overloaded", "outage"} {
		tei.SetInputLimit(0)
		tei.SetOverloaded(false)
		tei.SetHealthy(true)
		tei.SetEmbedOutage(false)
		want := core.TopicTextEmbedderUnavailable
		if state == "whole input rejected" {
			tei.SetInputLimit(len(query) - 1)
			want = testkit.TopicSemanticWantQueryTooLong
		}
		if state == "overloaded" {
			tei.SetOverloaded(true)
		}
		if state == "outage" {
			tei.SetHealthy(false)
			tei.SetEmbedOutage(true)
		}
		for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			t.Run(state+"/"+mode, func(t *testing.T) {
				req := tsInMode(query, testkit.TopicModeArg(mode))
				loggingRefusalPair(t, d, req, kvBot(d), core.TopicTierEmbedder, false, want)
			})
		}
	}
	// The query is allowed only in its designated query-log column. Every
	// other column, invocation row and diagnostic remains free of it.
	for _, row := range loggingRows(t, d) {
		if !row.Text.Valid || row.Text.String != query {
			t.Fatal("query log did not retain exact submitted query")
		}
		row.Text = sql.NullString{}
		if strings.Contains(fmt.Sprintf("%+v", row), query) {
			t.Fatal("query escaped its designated column")
		}
	}
	if strings.Contains(d.Serve.Output.String(), query) {
		t.Fatal("query appeared in diagnostics")
	}
	inv, err := testkit.ReadInvocationLogStateDir(topicStepCtx(t), d.StateDir)
	if err != nil || len(inv) != 0 {
		t.Fatalf("embedding refusal invocation log: %v %+v", err, inv)
	}
}

func TestTopicsLogging_EmbeddingModeContinuations(t *testing.T) {
	t.Parallel()
	d := loggingDeployment(t, true, nil)
	loggingSeed(t, d, testkit.TopicSemanticSeeds())
	testkit.WaitTopicEmbedded(t, d.StateDir)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
		req.K = testkit.TopicKArg(1)
		for _, surface := range pgSurfaces {
			before, start := len(loggingRows(t, d)), time.Now()
			pages := d.TopicPages(t, t.Context(), req, kvBot(d), 0, surface)
			end, rows := time.Now(), loggingRows(t, d)
			if len(pages) < 2 || len(rows) != before+len(pages) {
				t.Fatal("embedding pages did not each log a pair")
			}
			for i, page := range pages {
				r := req
				if i > 0 {
					r = testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(pages[i-1].NextCursor())}
				}
				loggingCheck(t, r, page, rows[before+i], false, *req.K, start, end)
			}
		}
	}
}

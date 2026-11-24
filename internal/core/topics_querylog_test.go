package core_test

// Topic logging gates and failure isolation on all eleven operations and both
// core forms. Row content and surface parity belong to topics_logging_test.go.

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// logRunTQ adapts shared surface fixtures to the two core entry points.
func logRunTQ(ctx context.Context, e *addEnvTO, stateDir bool, r testkit.TopicRequest, caller core.CallerDeclaration, opts ...core.TopicOption) (core.TopicResult, error) {
	common := core.TopicRequest{Caller: caller}
	if r.Owner != nil {
		common.Owner, common.OwnerSupplied = *r.Owner, true
	}
	if r.Intent != nil {
		common.Intent, common.IntentSupplied = *r.Intent, true
	}
	pg := core.TopicPageParams{}
	if r.K != nil {
		pg.K, pg.KSupplied = *r.K, true
	}
	if r.MaxTotal != nil {
		pg.MaxTotal, pg.MaxTotalSupplied = *r.MaxTotal, true
	}
	if r.Cursor != nil {
		pg.Cursor, pg.CursorSupplied = *r.Cursor, true
	}
	key := ""
	if r.Key != nil {
		key = *r.Key
	}
	opts = append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)
	switch r.Op {
	case testkit.TopicOpUsage:
		req := common
		if stateDir {
			return core.TopicUsageStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicUsage(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpAdd:
		req := core.TopicAddRequest{TopicRequest: common, Key: key, KeySupplied: r.Key != nil, Values: testkit.CoreTopicStrings(r.Values...)}
		if stateDir {
			return core.TopicAddStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicAdd(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpRemove:
		req := core.TopicRemoveRequest{TopicRequest: common, Key: key, KeySupplied: r.Key != nil, Values: testkit.CoreTopicStrings(r.Values...)}
		if stateDir {
			return core.TopicRemoveStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicRemove(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpDelete:
		req := core.TopicDeleteRequest{TopicRequest: common, Key: key, KeySupplied: r.Key != nil}
		if stateDir {
			return core.TopicDeleteStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicDelete(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpGet:
		req := core.TopicGetRequest{TopicRequest: common, TopicPageParams: pg, Key: key, KeySupplied: r.Key != nil}
		if stateDir {
			return core.TopicGetStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicGet(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpList:
		req := core.TopicListRequest{TopicRequest: common, TopicPageParams: pg}
		if stateDir {
			return core.TopicListStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicList(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpOwners:
		req := core.TopicOwnersRequest{TopicRequest: common, TopicPageParams: pg}
		if stateDir {
			return core.TopicOwnersStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicOwners(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpSearch:
		req := core.TopicSearchRequest{TopicRequest: common, TopicPageParams: pg, Key: key, KeySupplied: r.Key != nil}
		if r.Text != nil {
			req.Text, req.TextSupplied = *r.Text, true
		}
		if r.Mode != nil {
			req.Mode, req.ModeSupplied = *r.Mode, true
		}
		if stateDir {
			return core.TopicSearchStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicSearch(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpAliasAdd:
		req := core.TopicAliasAddRequest{TopicRequest: common, Key: key, KeySupplied: r.Key != nil, Aliases: testkit.CoreTopicAliases(r.Aliases...), AliasesSupplied: r.Aliases != nil && len(r.Aliases) == 0}
		if stateDir {
			return core.TopicAliasAddStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicAliasAdd(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpAliasRemove:
		req := core.TopicAliasRemoveRequest{TopicRequest: common, Key: key, KeySupplied: r.Key != nil, Aliases: testkit.CoreTopicAliases(r.Aliases...), AliasesSupplied: r.Aliases != nil && len(r.Aliases) == 0}
		if stateDir {
			return core.TopicAliasRemoveStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicAliasRemove(ctx, e.fx.h.Store, req, opts...)
	case testkit.TopicOpMerge:
		req := core.TopicMergeRequest{TopicRequest: common}
		if r.IntoKey != nil {
			req.IntoKey, req.IntoKeySupplied = *r.IntoKey, true
		}
		if r.FromKey != nil {
			req.FromKey, req.FromKeySupplied = *r.FromKey, true
		}
		if stateDir {
			return core.TopicMergeStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicMerge(ctx, e.fx.h.Store, req, opts...)
	}
	panic("unknown operation")
}

func logCountsTQ(t *testing.T, e *addEnvTO) (int, int) {
	t.Helper()
	ctx := context.Background()
	rows, err := testkit.ReadQueryLog(ctx, e.fx.h.Store)
	if err != nil {
		t.Fatal(err)
	}
	n, err := testkit.CountTopicQueryLog(ctx, e.fx.h.Store)
	if err != nil {
		t.Fatal(err)
	}
	return len(rows), n
}

func logWantDeltaTQ(t *testing.T, e *addEnvTO, a, b, want int) {
	t.Helper()
	x, y := logCountsTQ(t, e)
	if x-a != want || y-b != want {
		t.Fatalf("row pair delta=(%d,%d), want (%d,%d)", x-a, y-b, want, want)
	}
}

func TestTopicsQueryLog_NoRowCallerMatrix(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := loadOpenTopicFixtureTI(t, secrets)
	testkit.RecordTopicTx(t, fx.h.Store)
	testkit.RecordTopicTx(t, open.h.Store)
	testkit.LogTopicTxToFile(t)
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	for _, state := range testkit.TopicDeploymentStates {
		for _, entry := range entries {
			if entry.TopicExpectation(state).Outcome != testkit.TopicRefused {
				continue
			}
			t.Run(state.String()+"/"+entry.Name, func(t *testing.T) {
				f, d := fx.stateTI(t, state, entry, open)
				e := &addEnvTO{fx: f, d: d}
				for _, sd := range []bool{false, true} {
					if sd && state == testkit.TopicStateUnresolved {
						continue
					}
					for _, op := range testkit.TopicOperations {
						a, b := logCountsTQ(t, e)
						_, err := logRunTQ(context.Background(), e, sd, testkit.TopicLoggingBaseRequest(op.Op), secrets.declareCV(entry))
						if !errors.Is(err, core.ErrTopicCallerIdentityRequired) {
							t.Fatalf("%s stateDir=%v: %v", op.Op, sd, err)
						}
						logWantDeltaTQ(t, e, a, b, 0)
					}
				}
			})
		}
	}
}

func TestTopicsQueryLog_OffAndTier2(t *testing.T) {
	e := newAddEnvTO(t)
	for _, sd := range []bool{false, true} {
		for _, op := range testkit.TopicOperations {
			for _, refused := range []bool{false, true} {
				t.Run(string(op.Op)+"/"+map[bool]string{false: "store", true: "stateDir"}[sd]+"/"+map[bool]string{false: "success", true: "tier4"}[refused], func(t *testing.T) {
					r := testkit.TopicLoggingBaseRequest(op.Op)
					caller := core.DeclareCaller(e.fx.secrets.admin.Reveal())
					r.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
					if op.Op == testkit.TopicOpOwners {
						r.Owner = nil
					}
					if refused {
						caller = core.DeclareCaller(testkit.TopicUsageBotOne.Owner)
						r.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
					}
					a, b := logCountsTQ(t, e)
					_, err := logRunTQ(context.Background(), e, sd, r, caller, core.WithTopicQueryLogging(false))
					if refused {
						if tier, ok := core.TopicErrorTier(err); !ok || tier != core.TopicTierAdmin {
							t.Fatalf("expected tier4: %v", err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					logWantDeltaTQ(t, e, a, b, 0)
					_, err = logRunTQ(context.Background(), e, sd, r, caller, core.WithTopicDatabaseProbe(func(context.Context) bool { return false }))
					if !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
						t.Fatalf("tier2: %v", err)
					}
					logWantDeltaTQ(t, e, a, b, 0)
				})
			}
		}
	}
}

func TestTopicsQueryLog_SwallowedFailures(t *testing.T) {
	e := newAddEnvTO(t)
	for _, sd := range []bool{false, true} {
		for _, op := range testkit.TopicOperations {
			for _, refusal := range []bool{false, true} {
				for _, companion := range []bool{false, true} {
					t.Run(string(op.Op)+"/"+map[bool]string{false: "store", true: "stateDir"}[sd]+"/"+map[bool]string{false: "success", true: "refusal"}[refusal]+"/"+map[bool]string{false: "parent", true: "companion"}[companion], func(t *testing.T) {
						caller := core.DeclareCaller(e.fx.secrets.admin.Reveal())
						r := testkit.TopicLoggingBaseRequest(op.Op)
						r.Owner = testkit.TopicOwnerArg(distinctPosterTE(t))
						if op.Op == testkit.TopicOpOwners {
							r.Owner = nil
						}
						if refusal {
							r.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
							if op.Op == testkit.TopicOpGet || op.Op == testkit.TopicOpList || op.Op == testkit.TopicOpOwners || op.Op == testkit.TopicOpSearch {
								r = testkit.TopicRequest{Op: op.Op, Cursor: testkit.TopicCursorArg(testkit.TopicLogMarker(t))}
							}
						}
						healthy, herr := logRunTQ(context.Background(), e, sd, r, caller)
						// A repeated fresh add confirms the same state; use that result as the twin.
						if op.Op == testkit.TopicOpAdd && herr == nil {
							healthy, herr = logRunTQ(context.Background(), e, sd, r, caller)
						}
						a, b := logCountsTQ(t, e)
						br, restore := testkit.BreakQueryLog, testkit.RestoreQueryLog
						if companion {
							br, restore = testkit.BreakTopicQueryLog, testkit.RestoreTopicQueryLog
						}
						if err := br(context.Background(), e.fx.h.Store); err != nil {
							t.Fatal(err)
						}
						var diag bytes.Buffer
						broken, berr := logRunTQ(context.Background(), e, sd, r, caller, core.WithTopicQueryLogDiagnostics(&diag))
						if err := restore(context.Background(), e.fx.h.Store); err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(broken, healthy) || errorTextTQ(berr) != errorTextTQ(herr) {
							t.Fatalf("logging failure changed outcome: healthy=%v broken=%v", herr, berr)
						}
						if refusal {
							if tier, ok := core.TopicErrorTier(berr); !ok || tier != core.TopicTierValidation {
								t.Fatalf("wanted tier5: %v", berr)
							}
						} else if berr != nil {
							t.Fatal(berr)
						}
						if strings.Count(diag.String(), "\n") != 1 {
							t.Fatalf("diagnostic lines=%d", strings.Count(diag.String(), "\n"))
						}
						for _, secret := range []string{derefTQ(r.Key), derefTQ(r.Owner), derefTQ(r.Text), derefTQ(r.Cursor), testkit.TopicAddValueFirst, testkit.TopicAliasWombat, e.fx.secrets.admin.Reveal()} {
							if secret != "" && strings.Contains(diag.String(), secret) {
								t.Error("diagnostic leaked submitted input")
							}
						}
						logWantDeltaTQ(t, e, a, b, 0)
						_, _ = logRunTQ(context.Background(), e, sd, r, caller)
						logWantDeltaTQ(t, e, a, b, 1)
					})
				}
			}
		}
	}
}

func derefTQ(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
func errorTextTQ(e error) string {
	if e == nil {
		return ""
	}
	return e.Error()
}

func TestTopicsQueryLog_OversizedAliasesKeepEarlierRefusal(t *testing.T) {
	e := newAddEnvTO(t)
	over := testkit.TopicAliasCallLimitCases().Over
	for _, sd := range []bool{false, true} {
		for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
			for _, tier := range []int{4, 5} {
				t.Run(string(op)+"/"+map[bool]string{false: "store", true: "stateDir"}[sd]+"/"+map[int]string{4: "tier4", 5: "tier5"}[tier], func(t *testing.T) {
					r := testkit.TopicAliasReq(op, testkit.TopicKeyPlaceholder, over...)
					caller := core.DeclareCaller(testkit.TopicUsageBotOne.Owner)
					want := core.ErrTopicAdminCallerRequired
					if tier == 4 {
						r.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
					} else {
						r.Key = nil
						want = core.ErrTopicKeyRequired
					}
					a, b := logCountsTQ(t, e)
					_, err := logRunTQ(context.Background(), e, sd, r, caller)
					if err == nil || err.Error() != want.Error() {
						t.Fatalf("actual earlier refusal=%v want=%v", err, want)
					}
					logWantDeltaTQ(t, e, a, b, 1)
					rows, err := testkit.ReadQueryLog(context.Background(), e.fx.h.Store)
					if err != nil {
						t.Fatal(err)
					}
					row := rows[len(rows)-1]
					if !row.Refused || row.RefusalReason.String != want.Error() || !reflect.DeepEqual(testkit.DecodeTopicLogParams(t, row), testkit.TopicLogParams{}) {
						t.Fatal("oversized alias exception changed actual refusal or retained parameters")
					}
					for _, opt := range []core.TopicOption{core.WithTopicQueryLogging(false), core.WithTopicDeployment(core.Deployment{})} {
						a, b := logCountsTQ(t, e)
						_, _ = logRunTQ(context.Background(), e, sd, r, caller, opt)
						logWantDeltaTQ(t, e, a, b, 0)
					}
					d := e.d
					d.Kind = core.DeploymentConfigError
					r.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
					a, b = logCountsTQ(t, e)
					_, _ = logRunTQ(context.Background(), e, sd, r, core.DeclareCaller(e.fx.secrets.admin.Reveal()), core.WithTopicDeployment(d))
					logWantDeltaTQ(t, e, a, b, 0)
				})
			}
		}
	}
}

func TestTopicsQueryLog_StagedAddPublishesOnePairAtReturn(t *testing.T) {
	e := newAddEnvTO(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a, b := logCountsTQ(t, e)
	_, _, _, call, release := stPausedTS(t, e, ctx)
	defer release()
	logWantDeltaTQ(t, e, a, b, 0)
	release()
	call.wait(t, "logged staged add")
	if call.err != nil {
		t.Fatal(call.err)
	}
	logWantDeltaTQ(t, e, a, b, 1)
}

func TestTopicsQueryLog_DatabaseFailureAfterClassification(t *testing.T) {
	for _, sd := range []bool{false, true} {
		t.Run(map[bool]string{false: "store", true: "stateDir"}[sd], func(t *testing.T) {
			e := newAddEnvTO(t)
			a, b := logCountsTQ(t, e)
			t.Run("held lock", func(t *testing.T) {
				testkit.HoldStoreWriteLock(t, e.fx.h.StateDir)
				ctx, cancel := context.WithTimeout(context.Background(), store.BusyTimeout+time.Minute)
				defer cancel()
				_, err := logRunTQ(ctx, e, sd, testkit.TopicLoggingBaseRequest(testkit.TopicOpAdd), core.DeclareCaller(testkit.TopicUsageBotOne.Owner))
				if !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
					t.Fatalf("locked write: %v", err)
				}
			})
			// The child's cleanup released the lock; no delayed refusal row appears.
			logWantDeltaTQ(t, e, a, b, 0)
		})
	}
}

func TestTopicsQueryLog_OtherStagedCallsPublishOnePair(t *testing.T) {
	for _, kind := range []string{"remove", "aliasAdd", "merge", "capRefusal"} {
		t.Run(kind, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner, key := testkit.TopicUsageBotOne.Owner, testkit.TopicStoreKeys[0].Written
			ctx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			switch kind {
			case "remove":
				// Store seed and pause helpers already pin the over-threshold route.
				a, b := logCountsTQ(t, e)
				_, _, _, call, release := stHeldRmTS(t, e, ctx, owner, key)
				defer release()
				logWantDeltaTQ(t, e, a, b, 0)
				release()
				call.wait(t, "logged staged remove")
				if call.err != nil {
					t.Fatal(call.err)
				}
				logWantDeltaTQ(t, e, a, b, 1)
			case "aliasAdd":
				e.stAliasWorldTS(t, owner, key, true)
				a, b := logCountsTQ(t, e)
				_, call, release := stAliasHeldTS(t, e, ctx, owner, key)
				defer release()
				logWantDeltaTQ(t, e, a, b, 0)
				release()
				call.wait(t, "logged staged alias add")
				if call.err != nil {
					t.Fatal(call.err)
				}
				logWantDeltaTQ(t, e, a, b, 1)
			case "merge":
				into, from, _ := testkit.TopicMergeCollapseSet(testkit.TopicMergeAtLimit, 1)
				testkit.SeedTopicMergeValues(t, e.fx.h.Store, owner, into, from)
				a, b := logCountsTQ(t, e)
				call, release := stHeldMergeTS(t, e, ctx, owner)
				defer release()
				logWantDeltaTQ(t, e, a, b, 0)
				release()
				call.wait(t)
				if call.err != nil {
					t.Fatal(call.err)
				}
				logWantDeltaTQ(t, e, a, b, 1)
			case "capRefusal":
				values := testkit.TopicStoreBulkValues(testkit.TopicReadBoundMutationValues)
				testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0], nil, values...)
				caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValues, 1)
				req := e.adminReqTO(owner, key, values...)
				a, b := logCountsTQ(t, e)
				_, err := core.TopicAdd(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d), core.WithTopicsConfig(caps.Config()))
				if tier, ok := core.TopicErrorTier(err); !ok || tier != core.TopicTierCap {
					t.Fatalf("staged cap refusal: %v", err)
				}
				logWantDeltaTQ(t, e, a, b, 1)
			}
		})
	}
}

func TestTopicsQueryLog_AdminConfigErrorGateAndAliasPresence(t *testing.T) {
	e := newAddEnvTO(t)
	d := e.d
	d.Kind = core.DeploymentConfigError
	admin := core.DeclareCaller(e.fx.secrets.admin.Reveal())
	for _, sd := range []bool{false, true} {
		for _, op := range testkit.TopicOperations {
			for _, refusal := range []bool{false, true} {
				r := testkit.TopicLoggingBaseRequest(op.Op)
				r.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
				if op.Op == testkit.TopicOpOwners {
					r.Owner = nil
				}
				if refusal {
					r.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
					if op.Op == testkit.TopicOpOwners {
						r.K = testkit.TopicKArg(0)
					}
				}
				a, b := logCountsTQ(t, e)
				_, err := logRunTQ(context.Background(), e, sd, r, admin, core.WithTopicDeployment(d))
				if !refusal && err != nil {
					t.Fatal(err)
				}
				if refusal {
					if tier, ok := core.TopicErrorTier(err); !ok || tier != core.TopicTierValidation {
						t.Fatalf("expected tier5: %v", err)
					}
				}
				logWantDeltaTQ(t, e, a, b, 0)
			}
		}
	}
	for _, sd := range []bool{false, true} {
		for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
			for _, aliases := range [][]string{nil, {}, {testkit.TopicAliasWombat}} {
				r := testkit.TopicAliasReq(op, testkit.TopicKeyPlaceholder, aliases...)
				r.Owner = testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)
				a, b := logCountsTQ(t, e)
				_, _ = logRunTQ(context.Background(), e, sd, r, admin)
				logWantDeltaTQ(t, e, a, b, 1)
				rows, err := testkit.ReadQueryLog(context.Background(), e.fx.h.Store)
				if err != nil {
					t.Fatal(err)
				}
				p := testkit.DecodeTopicLogParams(t, rows[len(rows)-1])
				if (p.Aliases == nil) != (aliases == nil) {
					t.Fatal("aliases omitted/empty presence changed")
				}
				if aliases != nil && !slices.Equal(*p.Aliases, aliases) {
					t.Fatal("aliases changed")
				}
			}
		}
	}
}

// Embedding refusals retain the normal Topic log row and companion.
func TestTopicsQueryLog_EmbeddingRefusalsStillLog(t *testing.T) {
	e, embed := semanticEnvTQ(t)
	for _, stateDir := range []bool{false, true} {
		for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			for _, off := range []bool{false, true} {
				r := testkit.TopicRequest{Op: testkit.TopicOpSearch, Text: testkit.TopicTextArg(testkit.TopicSemanticQuery), Mode: testkit.TopicModeArg(mode)}
				fault := &queryFaultTE{Embedder: embed.Embedder, err: &core.BackendRejectedInputError{StatusCode: 413, Err: errors.New(testkit.TopicSemanticMeaning)}}
				a, b := logCountsTQ(t, e.addEnvTO)
				_, err := logRunTQ(context.Background(), e.addEnvTO, stateDir, r, core.DeclareCaller(e.owner), core.WithTopicSemanticSearch(!off), core.WithTopicSearchEmbedder(fault, nil))
				want := core.ErrTopicQueryTooLong
				if off {
					want = core.ErrTopicSemanticSearchOff
				}
				if !errors.Is(err, want) {
					t.Fatal(err)
				}
				if _, tiered := core.TopicErrorTier(err); tiered != off {
					t.Fatalf("off=%v tiered=%v", off, tiered)
				}
				logWantDeltaTQ(t, e.addEnvTO, a, b, 1)
				rows, err := testkit.ReadQueryLog(context.Background(), e.fx.h.Store)
				if err != nil {
					t.Fatal(err)
				}
				last := rows[len(rows)-1]
				if !last.TopicParamsJSON.Valid {
					t.Fatal("refusal lost Topic companion")
				}
			}
		}
	}
}

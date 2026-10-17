package core_test

// Topic operation contracts through open-store and state-directory forms.
// Covers state-only results, exact bytes, folded keys, caps, usage, owner
// isolation, repeated/current-key writes, read shapes and merge lifecycle.
// RecordTopicTx and launched logs retain every budget/spacing check.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// topicsConfigTO writes f into fx's state directory and returns the
// config the loader reads from it, failing unless its caps are f.Want.
func topicsConfigTO(t *testing.T, fx *topicFixtureTI, f testkit.TopicsConfigFixture) config.TopicsConfig {
	t.Helper()
	f.Write(t, fx.h.StateDir)
	cfg, err := config.ReadTopicsConfig(fx.h.StateDir)
	if err != nil {
		t.Fatalf("ReadTopicsConfig(%s): %v", f.Name, err)
	}
	if got := testkit.TopicsCapsOf(cfg); got != f.Want {
		t.Fatalf("premise: %s loads caps %+v, want %+v", f.Name, got, f.Want)
	}
	return cfg
}

// encodeTO is res's one encoding.
func encodeTO(t *testing.T, res core.TopicUsageResult) []byte {
	t.Helper()
	b, err := core.EncodeTopicResult(res)
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	return b
}

// TestTopicsOps_UsageOwnerWithNoRecord: before any seed, an accepted
// owner reads every used figure as zero and every limit at its
// documented default, with no Topics config given, with topics.yaml
// absent and with it empty.
func TestTopicsOps_UsageOwnerWithNoRecord(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	d := fx.enforcedTI(t)
	ctx := context.Background()
	want := usageWantTI(store.TopicUsage{}, testkit.TopicsConfigDefaults())
	configs := []struct {
		name string
		opts func(t *testing.T) []core.TopicOption
	}{
		{"no Topics config given", func(*testing.T) []core.TopicOption { return nil }},
		{"topics.yaml absent", func(t *testing.T) []core.TopicOption {
			return []core.TopicOption{core.WithTopicsConfig(topicsConfigTO(t, fx, testkit.TopicsConfigAbsent()))}
		}},
		{"topics.yaml empty", func(t *testing.T) []core.TopicOption {
			return []core.TopicOption{core.WithTopicsConfig(topicsConfigTO(t, fx, testkit.TopicsConfigEmpty()))}
		}},
	}
	for _, c := range configs {
		for _, f := range topicFormsTI {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				for _, seed := range testkit.TopicUsageSeeds {
					if seed.Owner == testkit.TopicUsageHuman.Owner {
						continue // not accepted: the empty visibility.yaml lists no human caller
					}
					res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(seed.Owner)}, c.opts(t)...)
					if err != nil || res != want {
						t.Errorf("%s: usage = (%+v, %v), want (%+v, nil)", seed.Name, res, err, want)
					}
				}
			})
		}
	}
}

// TestTopicsOps_UsageSeededOwnerReadsOnlyItsOwn: once bot A alone is
// seeded (through the state directory, into the open database), bot A
// reads exactly its figures and bot B zeros; once bot B is seeded too,
// each reads exactly its own, never the other's.
func TestTopicsOps_UsageSeededOwnerReadsOnlyItsOwn(t *testing.T) {
	assertSeedsDistinctTI(t)
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	d := fx.enforcedTI(t)
	ctx := context.Background()
	a, b := testkit.TopicUsageBotOne, testkit.TopicUsageBotTwo
	caps := testkit.TopicsConfigDefaults()
	read := func(t *testing.T, f topicFormTI, owner string) core.TopicUsageResult {
		t.Helper()
		res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(owner)})
		if err != nil {
			t.Fatalf("usage: %v", err)
		}
		return res
	}

	testkit.SeedTopicUsageStateDir(t, fx.h.StateDir, a.Owner, a.Usage)
	for _, f := range topicFormsTI {
		t.Run("bot A seeded/"+f.name, func(t *testing.T) {
			if got, want := read(t, f, a.Owner), usageWantTI(a.Usage, caps); got != want {
				t.Errorf("bot A = %+v, want %+v", got, want)
			}
			if got, want := read(t, f, b.Owner), usageWantTI(store.TopicUsage{}, caps); got != want {
				t.Errorf("bot B = %+v, want zeros %+v", got, want)
			}
		})
	}

	testkit.SeedTopicUsage(t, fx.h.Store.DB(), b.Owner, b.Usage)
	for _, f := range topicFormsTI {
		t.Run("both seeded/"+f.name, func(t *testing.T) {
			for _, own := range []struct{ self, other testkit.TopicUsageSeed }{{a, b}, {b, a}} {
				got := read(t, f, own.self.Owner)
				if want := usageWantTI(own.self.Usage, caps); got != want {
					t.Errorf("%s = %+v, want its own %+v", own.self.Name, got, want)
				}
				if other := usageWantTI(own.other.Usage, caps); got == other {
					t.Errorf("%s read %s's figures", own.self.Name, own.other.Name)
				}
			}
		})
	}
}

// TestTopicsOps_UsageLimitsFromTopicsConfig: each limit equals the caps
// spec of the topics.yaml passed in, and every key the spec leaves out
// stays at its documented default; the used figures are unchanged. Core
// reads no topics.yaml itself: with every cap planted on disk and no
// config passed, the limits are the defaults.
func TestTopicsOps_UsageLimitsFromTopicsConfig(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	d := fx.enforcedTI(t)
	ctx := context.Background()
	seed := testkit.TopicUsageBotOne
	partial := testkit.TopicsConfigWith(testkit.TopicsCapsSpec{
		MaxTopics:       testkit.TopicsCap(testkit.TopicsPlantMaxTopics),
		MaxStorageBytes: testkit.TopicsCap(testkit.TopicsPlantMaxStorageBytes),
	})
	if partial.Want.MaxValues != testkit.TopicsConfigDefaultMaxValues {
		t.Fatalf("premise: the partial spec sets max_values")
	}
	fixtures := []testkit.TopicsConfigFixture{
		partial,
		testkit.TopicsConfigOnlyKey(testkit.TopicsConfigKeyMaxValues),
		testkit.TopicsConfigAllPlanted(),
	}
	for _, fixture := range fixtures {
		for _, f := range topicFormsTI {
			t.Run(fixture.Name+"/"+f.name, func(t *testing.T) {
				cfg := topicsConfigTO(t, fx, fixture)
				res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(seed.Owner)}, core.WithTopicsConfig(cfg))
				if want := usageWantTI(seed.Usage, fixture.Want); err != nil || res != want {
					t.Errorf("usage = (%+v, %v), want (%+v, nil)", res, err, want)
				}
			})
		}
	}

	all := testkit.TopicsConfigAllPlanted()
	all.Write(t, fx.h.StateDir)
	if all.Want == testkit.TopicsConfigDefaults() {
		t.Fatalf("premise: the planted caps are the defaults")
	}
	for _, f := range topicFormsTI {
		t.Run("planted on disk, none passed/"+f.name, func(t *testing.T) {
			res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(seed.Owner)})
			if want := usageWantTI(seed.Usage, testkit.TopicsConfigDefaults()); err != nil || res != want {
				t.Errorf("usage = (%+v, %v), want the defaults (%+v, nil)", res, err, want)
			}
		})
	}
}

// TestTopicsOps_UsageResultShape: the encoded usage result is one JSON
// object holding exactly SR-5.9's six keys, in order, each the result's
// figure, and nothing else.
func TestTopicsOps_UsageResultShape(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	d := fx.enforcedTI(t)
	seed := testkit.TopicUsageBotTwo
	for _, f := range topicFormsTI {
		t.Run(f.name, func(t *testing.T) {
			res, err := f.usage(context.Background(), fx, d, core.TopicRequest{Caller: core.DeclareCaller(seed.Owner)})
			if err != nil {
				t.Fatalf("usage: %v", err)
			}
			raw := encodeTO(t, res)
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
				t.Fatalf("first token = (%v, %v), want an object", tok, err)
			}
			var keys []string
			values := map[string]json.Number{}
			for dec.More() {
				k, err := dec.Token()
				if err != nil {
					t.Fatalf("key: %v", err)
				}
				var v json.Number
				if err := dec.Decode(&v); err != nil {
					t.Fatalf("value of %v: %v", k, err)
				}
				keys = append(keys, k.(string))
				values[k.(string)] = v
			}
			if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
				t.Fatalf("last token = (%v, %v), want the object's end", tok, err)
			}
			if _, err := dec.Token(); err == nil {
				t.Errorf("bytes follow the object")
			}
			if !slices.Equal(keys, testkit.TopicUsageResultKeys) {
				t.Errorf("keys = %v, want exactly %v", keys, testkit.TopicUsageResultKeys)
			}
			figures := []int64{res.TopicsUsed, res.TopicsLimit, res.ValuesUsed, res.ValuesLimit, res.BytesUsed, res.BytesLimit}
			for i, k := range testkit.TopicUsageResultKeys {
				if n, err := values[k].Int64(); err != nil || n != figures[i] {
					t.Errorf("%s = %v (%v), want %d", k, values[k], err, figures[i])
				}
			}
		})
	}
}

// TestTopicsOps_UsageIntentHasNoEffect: for an owner and for admin, the
// result with `intent` absent, supplied empty and supplied with a value
// is byte-identical.
func TestTopicsOps_UsageIntentHasNoEffect(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	d := fx.enforcedTI(t)
	callers := []struct {
		name string
		req  core.TopicRequest
	}{
		{"owner", core.TopicRequest{Caller: core.DeclareCaller(testkit.TopicUsageBotOne.Owner)}},
		{"admin", core.TopicRequest{Caller: core.DeclareCaller(secrets.admin.Reveal()), Owner: testkit.TopicUsageBotTwo.Owner, OwnerSupplied: true}},
	}
	intents := []struct {
		name     string
		intent   string
		supplied bool
	}{
		{"absent", "", false},
		{"supplied empty", "", true},
		{"supplied", testkit.DefaultMCPIntent, true},
	}
	for _, c := range callers {
		for _, f := range topicFormsTI {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				var first []byte
				for _, in := range intents {
					req := c.req
					req.Intent, req.IntentSupplied = in.intent, in.supplied
					res, err := f.usage(context.Background(), fx, d, req)
					if err != nil {
						t.Fatalf("%s: %v", in.name, err)
					}
					b := encodeTO(t, res)
					if first == nil {
						first = b
					} else if !bytes.Equal(b, first) {
						t.Errorf("intent %s: result %s, want %s", in.name, b, first)
					}
				}
			})
		}
	}
}

// TestTopicsOps_UsageIgnoresMessageAvailability: an upgrade in progress
// (the upgrade state row) and a failing connector (its source file gone,
// recorded by a cycle) refuse no usage call: each form still reads the
// owner's figures (SR-7.5; the reconcile note's ingest source and
// connector health). Usage takes no message-path option, so the message
// availability gate cannot be given to it.
func TestTopicsOps_UsageIgnoresMessageAvailability(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	d := fx.enforcedTI(t)
	testkit.SeedUpgradeState(t, fx.h.Store.DB(), 0, 1)
	fx.h.JSONL.RemoveSource(t)
	fx.h.JSONL.Cycle(t)
	seed := testkit.TopicUsageBotOne
	for _, f := range topicFormsTI {
		res, err := f.usage(context.Background(), fx, d, core.TopicRequest{Caller: core.DeclareCaller(seed.Owner)})
		if want := seededWantTI(seed.Owner); err != nil || res != want {
			t.Errorf("%s: usage = (%+v, %v), want (%+v, nil)", f.name, res, err, want)
		}
	}
}

// dbStateTO is what a read-only call must leave as it found it: the
// database file's bytes, its user_version and the enforcement latch.
type dbStateTO struct {
	bytes       []byte
	userVersion int
	latch       core.EnforcementLatch
}

// readDBStateTO reads dir's database state without writing: the file's
// bytes first, then user_version over a read-only handle
// (store.OpenReadOnly) and the latch (core.EnforcementLatchStateDir).
func readDBStateTO(t *testing.T, dir string) dbStateTO {
	t.Helper()
	ctx := context.Background()
	var st dbStateTO
	var err error
	if st.bytes, err = os.ReadFile(config.DBPath(dir)); err != nil {
		t.Fatalf("read the database file: %v", err)
	}
	s, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatalf("store.OpenReadOnly: %v", err)
	}
	defer func() { _ = s.Close() }()
	if err := s.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&st.userVersion); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if st.latch, err = core.EnforcementLatchStateDir(ctx, dir); err != nil {
		t.Fatalf("EnforcementLatchStateDir: %v", err)
	}
	return st
}

// TestTopicsOps_StateDirFormReadsOnly: a one-shot CLI call's usage
// (cliUsageTE: ResolveTopicDeploymentStateDir, then TopicUsageStateDir)
// with query logging disabled over a connector deployment never writes (Resolution 6):
//
//   - its database does not exist: the call reads it as empty and
//     creates nothing: admin naming a well-formed owner reads zeros and
//     the default limits, a bot is an unknown poster (refused), and the
//     state directory holds no database afterwards;
//   - its database exists, at the latest schema and holding the seeded
//     figures, with the enforcement latch unset (no process has resolved
//     the configured instance writably): admin reading a seeded owner,
//     that owner reading its own figures, and an unknown poster's refusal
//     each leave the database file's bytes and user_version unchanged
//     and the latch unset. Writable resolution of the same state would
//     set the latch (deployment_test.go).
func TestTopicsOps_StateDirFormReadsOnly(t *testing.T) {
	secrets := topicSecretsTI(t)
	ctx := context.Background()
	// This test isolates the read operation's effects; logging is covered by
	// topics_querylog_test.go and may write an existing database after a read.
	cliUsage := func(ctx context.Context, dir string, req core.TopicRequest) (core.TopicUsageResult, error) {
		d := resolveTopicTI(t, dir)
		return core.TopicUsageStateDir(ctx, dir, req, core.WithTopicDeployment(d), core.WithTopicQueryLogging(false))
	}
	bot := testkit.TopicUsageBotOne.Owner
	asAdmin := core.TopicRequest{Caller: core.DeclareCaller(secrets.admin.Reveal()), Owner: bot, OwnerSupplied: true}
	asBot := core.TopicRequest{Caller: core.DeclareCaller(bot)}

	t.Run("missing database", func(t *testing.T) {
		fx := loadTopicFixtureTI(t, secrets, false)
		dir := t.TempDir()
		testkit.ConnectorsSingle(fx.h.JSONL.Path).Write(t, dir)
		testkit.VisibilityEmpty().Write(t, dir)
		if d, err := core.ResolveTopicDeploymentStateDir(ctx, dir); err != nil || d.Kind != core.DeploymentConnector {
			t.Fatalf("premise: resolved to %q (%v), want a connector deployment", d.Kind, err)
		}

		res, err := cliUsage(ctx, dir, asAdmin)
		if want := usageWantTI(store.TopicUsage{}, testkit.TopicsConfigDefaults()); err != nil || res != want {
			t.Errorf("admin usage = (%+v, %v), want (%+v, nil)", res, err, want)
		}
		res, err = cliUsage(ctx, dir, asBot)
		assertTopicErrorTI(t, "bot over no database", res, err, core.ErrTopicCallerIdentityRequired, []string{bot}, secrets.admin)
		if _, err := os.Lstat(config.DBPath(dir)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the database exists after read-only calls (%v)", err)
		}
	})

	t.Run("existing database, latch unset", func(t *testing.T) {
		fx := loadTopicFixtureTI(t, secrets, true)
		dir := fx.h.StateDir
		// Closed, so nothing but the calls under test touches the file.
		if err := fx.h.Close(); err != nil {
			t.Fatalf("close the fixture store: %v", err)
		}
		testkit.ConnectorsSingle(fx.h.JSONL.Path).Write(t, dir)
		testkit.VisibilityEmpty().Write(t, dir)
		before := readDBStateTO(t, dir)
		if before.latch.Set {
			t.Fatalf("premise: the latch is set before any call")
		}
		if d, err := core.ResolveTopicDeploymentStateDir(ctx, dir); err != nil || d.Kind != core.DeploymentConnector {
			t.Fatalf("premise: resolved to %q (%v), want a connector deployment", d.Kind, err)
		}

		calls := []struct {
			name  string
			req   core.TopicRequest
			check func(t *testing.T, res core.TopicUsageResult, err error)
		}{
			{"admin reads a seeded owner", asAdmin, func(t *testing.T, res core.TopicUsageResult, err error) {
				if want := seededWantTI(bot); err != nil || res != want {
					t.Errorf("admin usage = (%+v, %v), want (%+v, nil)", res, err, want)
				}
			}},
			{"the owner reads its own", asBot, func(t *testing.T, res core.TopicUsageResult, err error) {
				if want := seededWantTI(bot); err != nil || res != want {
					t.Errorf("owner usage = (%+v, %v), want (%+v, nil)", res, err, want)
				}
			}},
			{"an unknown poster is refused", core.TopicRequest{Caller: core.DeclareCaller(testkit.CallerUnknownPosterID)}, func(t *testing.T, res core.TopicUsageResult, err error) {
				assertTopicErrorTI(t, "unknown poster", res, err, core.ErrTopicCallerIdentityRequired, []string{testkit.CallerUnknownPosterID}, secrets.admin)
			}},
		}
		for _, c := range calls {
			t.Run(c.name, func(t *testing.T) {
				res, err := cliUsage(ctx, dir, c.req)
				c.check(t, res, err)
				after := readDBStateTO(t, dir)
				if !bytes.Equal(after.bytes, before.bytes) {
					t.Errorf("the database file's bytes changed")
				}
				if after.userVersion != before.userVersion {
					t.Errorf("user_version = %d, want %d unchanged", after.userVersion, before.userVersion)
				}
				if after.latch.Set {
					t.Errorf("the call set the enforcement latch (at %v)", after.latch.SetAt)
				}
			})
		}
	})
}

// TestTopicsOps_AdminUnknownOwnerReadsAsOwnerWithNoTopics: admin naming
// a well-formed owner with no record (unknown to recall, or of an
// unconfigured instance) reads zeros and the limits, byte-identical to
// an accepted owner with no Topics reading its own usage, under the
// default caps and a custom spec.
func TestTopicsOps_AdminUnknownOwnerReadsAsOwnerWithNoTopics(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	d := fx.enforcedTI(t)
	ctx := context.Background()
	configs := []struct {
		name string
		opts func(t *testing.T) []core.TopicOption
	}{
		{"default caps", func(*testing.T) []core.TopicOption { return nil }},
		{"custom caps", func(t *testing.T) []core.TopicOption {
			return []core.TopicOption{core.WithTopicsConfig(topicsConfigTO(t, fx, testkit.TopicsConfigAllPlanted()))}
		}},
	}
	for _, c := range configs {
		for _, f := range topicFormsTI {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				opts := c.opts(t)
				own, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(testkit.TopicUsageBotOne.Owner)}, opts...)
				if err != nil {
					t.Fatalf("owner usage: %v", err)
				}
				if own.TopicsUsed != 0 || own.ValuesUsed != 0 || own.BytesUsed != 0 {
					t.Fatalf("premise: the unseeded owner reads %+v, want zeros", own)
				}
				want := encodeTO(t, own)
				for _, target := range []string{testkit.CallerUnknownPosterID, testkit.CallerUnconfiguredInstancePosterID} {
					res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(secrets.admin.Reveal()), Owner: target, OwnerSupplied: true}, opts...)
					if err != nil {
						t.Fatalf("admin usage: %v", err)
					}
					if got := encodeTO(t, res); !bytes.Equal(got, want) {
						t.Errorf("admin usage of an owner with no record = %s, want the owner-with-no-Topics result %s", got, want)
					}
				}
			})
		}
	}
}

// ---------------------------------------------------------------------------
// Add (Epic 6b)
// ---------------------------------------------------------------------------

// addEnvTO is an unseeded enforced connector deployment. Each add case acts
// as admin for its own fresh owner (distinctPosterTE), so cases share the
// fixture and never each other's usage.
type addEnvTO struct {
	fx *topicFixtureTI
	d  core.Deployment
	// txLog is the file the transactions of every store handle opened after
	// the fixture are appended to (testkit.LogTopicTxToFile).
	txLog string
	// rec records the fixture handle's transactions.
	rec *testkit.TopicTxRecorder
}

func newAddEnvTO(t *testing.T) *addEnvTO {
	t.Helper()
	fx := loadTopicFixtureTI(t, topicSecretsTI(t), false)
	// The open-store form's transactions are recorded and checked against
	// SR-17.6 at cleanup; the state-directory form opens its own handle per
	// call, so its transactions come from the log file, checked the same way.
	rec := testkit.RecordTopicTx(t, fx.h.Store)
	return &addEnvTO{fx: fx, d: fx.enforcedTI(t), txLog: testkit.LogTopicTxToFile(t), rec: rec}
}

// addFormTO is one core form of the add operation: serve's open-store form
// and the CLI's state-directory form, each with d as the deployment.
type addFormTO struct {
	name string
	add  func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicAddRequest, opts ...core.TopicOption) (core.TopicAddResult, error)
}

var addFormsTO = []addFormTO{
	{"open store", func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicAddRequest, opts ...core.TopicOption) (core.TopicAddResult, error) {
		return core.TopicAdd(ctx, fx.h.Store, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
	}},
	{"state directory", func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicAddRequest, opts ...core.TopicOption) (core.TopicAddResult, error) {
		return core.TopicAddStateDir(ctx, fx.h.StateDir, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
	}},
}

// adminReqTO is an add by admin for owner.
func (e *addEnvTO) adminReqTO(owner, key string, items ...[]byte) core.TopicAddRequest {
	req := testkit.CoreTopicAddRequest(core.DeclareCaller(e.fx.secrets.admin.Reveal()), key, items...)
	req.Owner, req.OwnerSupplied = owner, true
	return req
}

// usageTO is owner's usage, read from the open store.
func (e *addEnvTO) usageTO(t *testing.T, owner string) store.TopicUsage {
	t.Helper()
	u, err := e.fx.h.Store.TopicUsage(context.Background(), owner)
	if err != nil {
		t.Fatalf("TopicUsage: %v", err)
	}
	return u
}

// addCallTO runs one add as admin for owner on form f.
func (e *addEnvTO) addCallTO(f addFormTO, owner, key string, items [][]byte, opts ...core.TopicOption) (core.TopicAddResult, error) {
	return f.add(context.Background(), e.fx, e.d, e.adminReqTO(owner, key, items...), opts...)
}

// refuseTO runs an add and checks it is refused with exactly want and
// leaves owner's usage as before.
func (e *addEnvTO) refuseTO(t *testing.T, what string, f addFormTO, owner, key string, items [][]byte, want *core.TopicError, opts ...core.TopicOption) {
	t.Helper()
	before := e.usageTO(t, owner)
	res, err := e.addCallTO(f, owner, key, items, opts...)
	assertAddErrorTO(t, what, res, err, want, nil, e.fx.secrets.admin)
	if after := e.usageTO(t, owner); after != before {
		t.Errorf("%s: usage %+v after the refusal, want %+v unchanged", what, after, before)
	}
}

// okTO runs an add that must succeed and returns its result.
func (e *addEnvTO) okTO(t *testing.T, what string, f addFormTO, owner, key string, items [][]byte, opts ...core.TopicOption) core.TopicAddResult {
	t.Helper()
	res, err := e.addCallTO(f, owner, key, items, opts...)
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	return res
}

// assertAddErrorTO checks a refused add: err is exactly want (by errors.Is
// and byte for byte, with want's tier), the result is zero, and the error
// text holds none of submitted nor any of secrets.
func assertAddErrorTO(t *testing.T, what string, res core.TopicAddResult, err error, want *core.TopicError, submitted []string, secrets ...testkit.TestSecret) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error (result %+v), want %q", what, res, want.Error())
		return
	}
	if !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %q, want exactly %q", what, err.Error(), want.Error())
	}
	if tier, ok := core.TopicErrorTier(err); !ok || tier != want.Tier() {
		t.Errorf("%s: tier (%d, %v), want %d", what, tier, ok, want.Tier())
	}
	if res.Outcomes != nil {
		t.Errorf("%s: a refused call returned %+v", what, res)
	}
	for _, s := range submitted {
		if s != "" && strings.Contains(err.Error(), s) {
			t.Errorf("%s: the error text echoes a submitted value", what)
		}
	}
	testkit.AssertNoSecrets(t, what+" error", []byte(err.Error()), secrets...)
}

// addStepTO is one add of a sequence and its expectation: the result, and
// the usage change from the Topic it creates (stored: the written form of
// the key kept) and the new distinct values it stores.
type addStepTO struct {
	name         string
	key          string
	items        [][]byte
	createsTopic bool
	outcomes     []string
	stored       string
	stores       [][]byte
}

// runStepsTO runs steps for owner on form f, checking each result and the
// usage after it: the owner's usage on entry plus the steps' changes.
func (e *addEnvTO) runStepsTO(t *testing.T, f addFormTO, owner string, steps []addStepTO, opts ...core.TopicOption) {
	t.Helper()
	want := e.usageTO(t, owner)
	for _, s := range steps {
		res, err := e.addCallTO(f, owner, s.key, s.items, opts...)
		if err != nil || !slices.Equal(res.Outcomes, s.outcomes) {
			t.Fatalf("%s: (%+v, %v), want outcomes %v", s.name, res, err, s.outcomes)
		}
		if s.createsTopic {
			want.TopicsUsed++
			want.BytesUsed += int64(len(s.stored))
		}
		for _, v := range s.stores {
			want.ValuesUsed++
			want.BytesUsed += int64(len(v))
		}
		if got := e.usageTO(t, owner); got != want {
			t.Fatalf("%s: usage %+v, want %+v", s.name, got, want)
		}
	}
}

// addValueTO is the i-th distinct value of the placeholder size.
func addValueTO(i int) []byte {
	return testkit.TopicAddValueOfSize(i, 2*testkit.TopicStoreValueMinSize)
}

// TestTopicsOps_AddCreatesAndReportsOutcomes checks stored at every supplied position and independent usage changes.
func TestTopicsOps_AddCreatesAndReportsOutcomes(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	a, b, c, d := []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond), []byte(testkit.TopicAddValueThird), addValueTO(0)
	added, present, dup := core.TopicOutcomeStored, core.TopicOutcomeStored, core.TopicOutcomeStored
	steps := []addStepTO{
		{"the first add creates", key, [][]byte{a, b, a}, true, []string{added, added, dup}, key, [][]byte{a, b}},
		{"a later add to it", key, [][]byte{a, c}, false, []string{present, added}, "", [][]byte{c}},
		{"only present values", key, [][]byte{c, a, b, a}, false, []string{present, present, present, present}, "", nil},
		{"present, a new value and its repeat", key, [][]byte{a, d, d, b}, false, []string{present, added, dup, present}, "", [][]byte{d}},
	}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e.runStepsTO(t, f, distinctPosterTE(t), steps)
		})
	}
	// The state-directory form's own handles wrote their transactions to the
	// log, which cleanup checks against the row budget and the other limits.
	if recs, err := testkit.ReadTopicTxLog(e.txLog); err != nil || len(recs) == 0 {
		t.Errorf("the transaction log holds %d records (%v), want the state-directory form's", len(recs), err)
	}
}

// TestTopicsOps_AddValuesAreDistinctByExactBytes: values that differ only
// in case, in surrounding space or in Unicode normalization form are
// distinct, each stored; the same list again is all stored.
func TestTopicsOps_AddValuesAreDistinctByExactBytes(t *testing.T) {
	e := newAddEnvTO(t)
	base := testkit.TopicAddValueFirst
	items := testkit.TopicAddBytes(base, strings.ToUpper(base), base+" ", " "+base, testkit.TopicKeyAccented, testkit.TopicKeyAccentedDecomposed)
	allAdded := make([]string, len(items))
	allPresent := make([]string, len(items))
	for i := range items {
		allAdded[i], allPresent[i] = core.TopicOutcomeStored, core.TopicOutcomeStored
	}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e.runStepsTO(t, f, distinctPosterTE(t), []addStepTO{
				{"every spelling is new", testkit.TopicKeyPlaceholder, items, true, allAdded, testkit.TopicKeyPlaceholder, items},
				{"every spelling is present", testkit.TopicKeyPlaceholder, items, false, allPresent, "", nil},
			})
		})
	}
}

// TestTopicsOps_AddKeyResolvesByFoldedForm checks one current Topic and retained display spelling per folded key.
func TestTopicsOps_AddKeyResolvesByFoldedForm(t *testing.T) {
	e := newAddEnvTO(t)
	rotations := 0
	for _, set := range testkit.TopicKeyFoldSets {
		rotations = max(rotations, len(set.Members))
	}
	for _, f := range addFormsTO {
		for r := range rotations {
			t.Run(f.name, func(t *testing.T) {
				owner := distinctPosterTE(t)
				var steps []addStepTO
				next := 0
				for _, set := range testkit.TopicKeyFoldSets {
					if r >= len(set.Members) {
						continue
					}
					creator := set.Members[r]
					steps = append(steps, addStepTO{set.Name + ": " + creator.Name + " creates", creator.Input, [][]byte{addValueTO(next)},
						true, []string{core.TopicOutcomeStored}, creator.Written, [][]byte{addValueTO(next)}})
					next++
					for i, m := range set.Members {
						if i == r {
							continue
						}
						steps = append(steps, addStepTO{set.Name + ": " + m.Name + " adds", m.Input, [][]byte{addValueTO(next)},
							false, []string{core.TopicOutcomeStored}, "", [][]byte{addValueTO(next)}})
						next++
					}
				}
				e.runStepsTO(t, f, owner, steps)
			})
		}
	}
}

// TestTopicsOps_AddOwnerScoping: Topics and values are per owner. The same
// key and value added for two owners creates a Topic for each, with each
// owner's usage its own; a bot adds to its own owner's Topics, the same
// ones admin reaches with that bot's `owner`.
func TestTopicsOps_AddOwnerScoping(t *testing.T) {
	key, value := testkit.TopicKeyPlaceholder, [][]byte{[]byte(testkit.TopicAddValueFirst)}
	added := []string{core.TopicOutcomeStored}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e := newAddEnvTO(t) // its own fixture: the bot's owner is the same on every form
			ownerA, ownerB := distinctPosterTE(t), distinctPosterTE(t)
			bot := testkit.TopicUsageBotOne.Owner
			step := addStepTO{"creates", key, value, true, added, key, value}
			e.runStepsTO(t, f, ownerA, []addStepTO{step})
			e.runStepsTO(t, f, ownerB, []addStepTO{step})

			asBot := testkit.CoreTopicAddRequest(core.DeclareCaller(bot), key, value...)
			res, err := f.add(context.Background(), e.fx, e.d, asBot)
			if err != nil || !slices.Equal(res.Outcomes, added) {
				t.Fatalf("bot add = (%+v, %v), want it to create its own owner's Topic", res, err)
			}
			res, err = e.addCallTO(f, bot, key, value)
			if err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeStored}) {
				t.Errorf("admin add for the bot = (%+v, %v), want the bot's Topic, its value present", res, err)
			}
			if got, want := e.usageTO(t, bot), (store.TopicUsage{TopicsUsed: 1, ValuesUsed: 1, BytesUsed: int64(len(key) + len(value[0]))}); got != want {
				t.Errorf("bot usage = %+v, want %+v", got, want)
			}
			for _, o := range []string{ownerA, ownerB} {
				if got := e.usageTO(t, o); got.TopicsUsed != 1 || got.ValuesUsed != 1 {
					t.Errorf("owner usage %+v after another owner's add, want one Topic and one value", got)
				}
			}
		})
	}
}

// TestTopicsOps_AddResultShape checks only outcomes and exact state vocabulary.
func TestTopicsOps_AddResultShape(t *testing.T) {
	e := newAddEnvTO(t)
	v := []byte(testkit.TopicAddValueFirst)
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			res := e.okTO(t, "add", f, distinctPosterTE(t), testkit.TopicKeyPlaceholder, [][]byte{v, v})
			raw, err := core.EncodeTopicResult(res)
			if err != nil {
				t.Fatalf("EncodeTopicResult: %v", err)
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
				t.Fatalf("first token = (%v, %v), want an object", tok, err)
			}
			var keys []string
			var outcomes []string
			for dec.More() {
				k, err := dec.Token()
				if err != nil {
					t.Fatalf("key: %v", err)
				}
				keys = append(keys, k.(string))
				switch k {
				case "outcomes":
					err = dec.Decode(&outcomes)
				default:
					var skip json.RawMessage
					err = dec.Decode(&skip)
				}
				if err != nil {
					t.Fatalf("value of %v: %v", k, err)
				}
			}
			if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
				t.Fatalf("last token = (%v, %v), want the object's end", tok, err)
			}
			if _, err := dec.Token(); err == nil {
				t.Errorf("bytes follow the object")
			}
			if !slices.Equal(keys, testkit.TopicAddResultKeys) {
				t.Errorf("keys = %v, want exactly %v", keys, testkit.TopicAddResultKeys)
			}
			if !slices.Equal(outcomes, []string{core.TopicOutcomeStored, core.TopicOutcomeStored}) {
				t.Errorf("outcomes %v, want stored at every position", outcomes)
			}
		})
	}
}

// TestTopicsOps_AddIntentHasNoEffect: `intent` supplied, empty or absent
// gives the same result and the same change.
func TestTopicsOps_AddIntentHasNoEffect(t *testing.T) {
	e := newAddEnvTO(t)
	items := [][]byte{[]byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond), []byte(testkit.TopicAddValueFirst)}
	variants := []struct {
		name     string
		intent   string
		supplied bool
	}{{"absent", "", false}, {"empty", "", true}, {"given", distinctTE(t), true}}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			var first []byte
			for _, v := range variants {
				owner := distinctPosterTE(t)
				req := e.adminReqTO(owner, testkit.TopicKeyPlaceholder, items...)
				req.Intent, req.IntentSupplied = v.intent, v.supplied
				res, err := f.add(context.Background(), e.fx, e.d, req)
				if err != nil {
					t.Fatalf("%s: %v", v.name, err)
				}
				raw, err := core.EncodeTopicResult(res)
				if err != nil {
					t.Fatalf("EncodeTopicResult: %v", err)
				}
				if first == nil {
					first = raw
				} else if !bytes.Equal(raw, first) {
					t.Errorf("%s: result %s, want %s as with intent absent", v.name, raw, first)
				}
				if got, want := e.usageTO(t, owner), (store.TopicUsage{TopicsUsed: 1, ValuesUsed: 2,
					BytesUsed: int64(len(testkit.TopicKeyPlaceholder) + len(testkit.TopicAddValueFirst) + len(testkit.TopicAddValueSecond))}); got != want {
					t.Errorf("%s: usage %+v, want %+v", v.name, got, want)
				}
			}
		})
	}
}

// TestTopicsOps_AddPerCallLimit: the call's total bytes as received,
// duplicates counted, may be exactly the per-call limit and no more: one
// byte over is refused at tier 7 with the true total, before any change. The
// limit is on the bytes received, not their encoding: a call of escape-heavy
// text, one byte under the limit and several times it once JSON-encoded, is
// stored.
func TestTopicsOps_AddPerCallLimit(t *testing.T) {
	e := newAddEnvTO(t)
	lim := testkit.TopicAddCallLimitCases()
	key := testkit.TopicKeyPlaceholder
	if got := testkit.TopicAddEncodedSize(lim.EscapeHeavy); got <= core.TopicPerCallLimit {
		t.Fatalf("premise: the escape-heavy call encodes to %d bytes, want more than the limit", got)
	}
	allAdded := func(items [][]byte) []string {
		out := make([]string, len(items))
		for i := range out {
			out[i] = core.TopicOutcomeStored
		}
		return out
	}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.refuseTO(t, "one byte over", f, owner, key, lim.OverByOne, core.TopicValuesOverCallLimitError(lim.OverByOneTotal))
			if got := e.usageTO(t, owner); got != (store.TopicUsage{}) {
				t.Fatalf("usage %+v after the refusal, want none", got)
			}
			e.refuseTO(t, "several times the limit", f, owner, key, lim.FarOver, core.TopicValuesOverCallLimitError(lim.FarOverTotal))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"exactly the limit, duplicates counted", key, lim.Repeated, true, lim.RepeatedOutcomes, key, lim.Repeated[:1]},
			})
			e.runStepsTO(t, f, distinctPosterTE(t), []addStepTO{
				{"exactly the limit, every value distinct", key, lim.Distinct, true, allAdded(lim.Distinct), key, lim.Distinct},
			})
			e.runStepsTO(t, f, distinctPosterTE(t), []addStepTO{
				{"just under the limit in escape-heavy text", key, lim.EscapeHeavy, true, allAdded(lim.EscapeHeavy), key, lim.EscapeHeavy},
			})
		})
	}
}

// capOptTO is caps as the call's Topics config.
func capOptTO(c testkit.TopicsCaps) core.TopicOption { return core.WithTopicsConfig(c.Config()) }

// TestTopicsOps_AddValueSizeCap: a value over max_value_bytes is refused
// with its first position, the size and the cap, whatever its neighbours;
// one at the cap is stored; the check covers only values the call newly
// stores, so a present value over a since-lowered cap is no error; and a
// refused call that would create the Topic leaves none (a retry creates).
func TestTopicsOps_AddValueSizeCap(t *testing.T) {
	e := newAddEnvTO(t)
	size := 4 * testkit.TopicStoreValueMinSize
	caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValueBytes, int64(size))
	fits, over, fits2 := testkit.TopicAddValueOfSize(0, size), testkit.TopicAddValueOfSize(1, size+1), testkit.TopicAddValueOfSize(2, size)
	key := testkit.TopicKeyPlaceholder
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.refuseTO(t, "a value over the cap", f, owner, key, [][]byte{fits, over, fits2}, core.TopicValueTooLargeError(1, int64(size+1), int64(size)), capOptTO(caps))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"a retry creates", key, [][]byte{fits, fits2}, true, []string{core.TopicOutcomeStored, core.TopicOutcomeStored}, key, [][]byte{fits, fits2}},
			}, capOptTO(caps))

			// A present value over the cap: stored under the defaults first.
			other := distinctPosterTE(t)
			e.okTO(t, "an over-cap value under the defaults", f, other, key, [][]byte{over})
			res, err := e.addCallTO(f, other, key, [][]byte{over, fits}, capOptTO(caps))
			if err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeStored, core.TopicOutcomeStored}) {
				t.Errorf("present over-cap value with a new fitting one = (%+v, %v), want it no error", res, err)
			}
		})
	}
}

// TestTopicsOps_AddKeySizeCapOnlyWhenCreating: the key-size cap is on the
// key of a Topic the call creates, in bytes of the written form; an add
// through a longer fold-equal key to a live Topic is not subject to it.
func TestTopicsOps_AddKeySizeCapOnlyWhenCreating(t *testing.T) {
	e := newAddEnvTO(t)
	short, long := testkit.TopicKeyAccented, testkit.TopicKeyAccentedDecomposed
	if len(long) <= len(short) {
		t.Fatalf("premise: the decomposed spelling (%d bytes) is not longer than the precomposed (%d)", len(long), len(short))
	}
	caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxKeyBytes, int64(len(short)))
	vals := [][]byte{addValueTO(0)}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.refuseTO(t, "a created key over the cap", f, owner, long, vals, core.TopicKeyTooLargeError(int64(len(long)), int64(len(short))), capOptTO(caps))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"a key at the cap creates", short, vals, true, []string{core.TopicOutcomeStored}, short, vals},
				{"the longer fold-equal key adds", long, [][]byte{addValueTO(1)}, false, []string{core.TopicOutcomeStored}, "", [][]byte{addValueTO(1)}},
			}, capOptTO(caps))
		})
	}
}

// TestTopicsOps_AddEmbeddingBound: a value passes only when its bytes plus
// the Topic's whole key size plus the overhead are within the bound, for a
// Topic that exists (whose long key passed the caps then, PRD CE-16: the key
// cap has since been lowered below it) and for one the call creates (the new
// key's bytes); the refusal names the value's first position and the size,
// and changes nothing. The existing Topic's refusal and acceptance are CE-16's
// figures, then the bound's exact edge.
func TestTopicsOps_AddEmbeddingBound(t *testing.T) {
	e := newAddEnvTO(t)
	sc := testkit.TopicAddBypassScenario()
	first := testkit.TopicAddValueOfSize(0, sc.FirstSize)
	sized := func(i, size int) []byte { return testkit.TopicAddValueOfSize(i, size) }
	added := []string{core.TopicOutcomeStored}
	for _, f := range addFormsTO {
		t.Run(f.name+"/existing Topic", func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.runStepsTO(t, f, owner, []addStepTO{
				{"the long Topic is created", sc.Key, [][]byte{first}, true, added, sc.Key, [][]byte{first}},
			}, capOptTO(sc.CreateCaps))
			e.refuseTO(t, "a value over the bound", f, owner, sc.Key, [][]byte{sized(1, sc.AcceptedSize), sized(2, sc.RefusedSize)},
				core.TopicValueBoundError(1, sc.RefusedBound), capOptTO(sc.AddCaps))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"a value within the bound", sc.Key, [][]byte{sized(1, sc.AcceptedSize)}, false, added, "", [][]byte{sized(1, sc.AcceptedSize)}},
			}, capOptTO(sc.AddCaps))
			e.refuseTO(t, "one byte over the bound", f, owner, sc.Key, [][]byte{sized(3, sc.OverSize)}, core.TopicValueBoundError(0, sc.OverBound), capOptTO(sc.AddCaps))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"a value at the bound", sc.Key, [][]byte{sized(3, sc.FitSize)}, false, added, "", [][]byte{sized(3, sc.FitSize)}},
			}, capOptTO(sc.AddCaps))
		})
		t.Run(f.name+"/created Topic", func(t *testing.T) {
			caps, sc := testkit.TopicAddCreatedBound()
			owner := distinctPosterTE(t)
			e.refuseTO(t, "a value over the bound for the new key", f, owner, sc.Key, [][]byte{sized(0, sc.OverSize)}, core.TopicValueBoundError(0, sc.OverBound), capOptTO(caps))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"a value at the bound creates", sc.Key, [][]byte{sized(0, sc.FitSize)}, true, added, sc.Key, [][]byte{sized(0, sc.FitSize)}},
			}, capOptTO(caps))
		})
	}
}

// TestTopicsOps_AddTopicCap: the Topic cap is on creating a Topic; adding
// to a live Topic, through any of its keys, is not subject to it, and a
// refused creation leaves no Topic (after the cap is raised, the same call
// creates).
func TestTopicsOps_AddTopicCap(t *testing.T) {
	e := newAddEnvTO(t)
	low := testkit.TopicAddLoweredTopicCap()
	keys, caps := low.Keys, low.Caps
	added := []string{core.TopicOutcomeStored}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.runStepsTO(t, f, owner, []addStepTO{
				{"first Topic", keys[0], [][]byte{addValueTO(0)}, true, added, keys[0], [][]byte{addValueTO(0)}},
				{"second Topic", keys[1], [][]byte{addValueTO(1)}, true, added, keys[1], [][]byte{addValueTO(1)}},
			}, capOptTO(caps))
			e.refuseTO(t, "a third Topic", f, owner, keys[2], [][]byte{addValueTO(2)}, core.TopicCapTopicsError(low.Limit, low.Limit), capOptTO(caps))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"an existing Topic at the cap", keys[0], [][]byte{addValueTO(3)}, false, added, "", [][]byte{addValueTO(3)}},
				{"a fold-equal key at the cap", strings.ToUpper(keys[1]), [][]byte{addValueTO(4)}, false, added, "", [][]byte{addValueTO(4)}},
			}, capOptTO(caps))
			if got := e.usageTO(t, owner).TopicsUsed; got != 2 {
				t.Errorf("topics used = %d, want 2", got)
			}
			res := e.okTO(t, "the third Topic with the cap raised", f, owner, keys[2], [][]byte{addValueTO(2)})
			if len(res.Outcomes) == 0 {
				t.Errorf("retried creation returned no stored positions")
			}
		})
	}
}

// TestTopicsOps_AddValueCap: the value cap is on the owner's whole live
// values, across Topics, and checked only against newly stored values; a
// call mixing present and new values is refused whole, and an add of only
// present values at the cap is no error.
func TestTopicsOps_AddValueCap(t *testing.T) {
	e := newAddEnvTO(t)
	low := testkit.TopicAddLoweredValueCap()
	keys, caps, limit := low.Keys, low.Caps, low.Limit
	var vals [][]byte
	var added, present []string
	for i := range limit {
		vals = append(vals, addValueTO(int(i)))
		added = append(added, core.TopicOutcomeStored)
		present = append(present, core.TopicOutcomeStored)
	}
	extra := addValueTO(int(limit))
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.runStepsTO(t, f, owner, []addStepTO{
				{"values up to the cap", keys[0], vals, true, added, keys[0], vals},
				{"only present values at the cap", keys[0], vals, false, present, "", nil},
			}, capOptTO(caps))
			e.refuseTO(t, "one new value", f, owner, keys[0], [][]byte{extra}, core.TopicCapValuesError(limit, limit), capOptTO(caps))
			e.refuseTO(t, "present and new values", f, owner, keys[0], [][]byte{vals[0], extra}, core.TopicCapValuesError(limit, limit), capOptTO(caps))
			e.refuseTO(t, "a new value under another key", f, owner, keys[1], [][]byte{extra}, core.TopicCapValuesError(limit, limit), capOptTO(caps))
			if got := e.usageTO(t, owner); got.TopicsUsed != 1 || got.ValuesUsed != limit {
				t.Errorf("usage %+v after the refusals, want 1 Topic and %d values", got, limit)
			}
		})
	}
}

// TestTopicsOps_AddStorageCap: the storage cap counts the new values' bytes
// and, only when the call creates the Topic, its key's bytes: a cap of
// exactly key plus value passes, one less is refused; to an existing Topic
// a value is charged alone.
func TestTopicsOps_AddStorageCap(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	first, second := addValueTO(0), addValueTO(1)
	exact := int64(len(key) + len(first))
	capOf := func(n int64) core.TopicOption {
		return capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxStorageBytes, n))
	}
	added := []string{core.TopicOutcomeStored}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e.refuseTO(t, "one byte under key plus value", f, distinctPosterTE(t), key, [][]byte{first}, core.TopicCapStorageError(0, exact-1), capOf(exact-1))
			owner := distinctPosterTE(t)
			e.runStepsTO(t, f, owner, []addStepTO{
				{"exactly key plus value", key, [][]byte{first}, true, added, key, [][]byte{first}},
			}, capOf(exact))
			e.refuseTO(t, "a value past the cap", f, owner, key, [][]byte{second}, core.TopicCapStorageError(exact, exact), capOf(exact))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"a value charged without the key", key, [][]byte{second}, false, added, "", [][]byte{second}},
			}, capOf(exact+int64(len(second))))
		})
	}
}

// TestTopicsOps_AddOnlyPresentValuesChecksNoCap: an add whose every value is
// already present checks no cap, whatever the caps now are.
func TestTopicsOps_AddOnlyPresentValuesChecksNoCap(t *testing.T) {
	e := newAddEnvTO(t)
	none := testkit.TopicsCaps{}
	vals := [][]byte{addValueTO(0), addValueTO(1)}
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.okTO(t, "setup", f, owner, testkit.TopicKeyPlaceholder, vals)
			res := e.okTO(t, "all present under zero caps", f, owner, testkit.TopicKeyPlaceholder, [][]byte{vals[1], vals[0]}, capOptTO(none))
			if !slices.Equal(res.Outcomes, []string{core.TopicOutcomeStored, core.TopicOutcomeStored}) {
				t.Errorf("result %+v, want stored at both positions", res)
			}
		})
	}
}

// cliAddTO runs add over dir as a one-shot CLI call does: resolve
// read-only, load the admin secret, then the state-directory form.
func cliAddTO(ctx context.Context, dir string, req core.TopicAddRequest, opts ...core.TopicOption) (core.TopicAddResult, error) {
	d, err := core.ResolveTopicDeploymentStateDir(ctx, dir)
	if err != nil {
		return core.TopicAddResult{}, err
	}
	return core.TopicAddStateDir(ctx, dir, req, append([]core.TopicOption{core.WithTopicDeployment(d.LoadAdminSecret(dir))}, opts...)...)
}

// TestTopicsOps_AddStateDirFormCreatesNothingBeforeTargeting: the CLI form
// over a state directory with no database opens the store for writing only
// after tier 4: a call refused at tier 3 (an unknown poster) or tier 4
// (admin with no `owner`) leaves no database file.
func TestTopicsOps_AddStateDirFormCreatesNothingBeforeTargeting(t *testing.T) {
	secrets := topicSecretsTI(t)
	ctx := context.Background()
	fx := loadTopicFixtureTI(t, secrets, false)
	dir := t.TempDir()
	testkit.ConnectorsSingle(fx.h.JSONL.Path).Write(t, dir)
	testkit.VisibilityEmpty().Write(t, dir)
	if d, err := core.ResolveTopicDeploymentStateDir(ctx, dir); err != nil || d.Kind != core.DeploymentConnector {
		t.Fatalf("premise: resolved to %q (%v), want a connector deployment", d.Kind, err)
	}
	vals := [][]byte{[]byte(testkit.TopicAddValueFirst)}
	rows := []struct {
		name string
		req  core.TopicAddRequest
		want *core.TopicError
	}{
		{"tier 3: an unknown poster", testkit.CoreTopicAddRequest(core.DeclareCaller(testkit.CallerUnknownPosterID), testkit.TopicKeyPlaceholder, vals...), core.ErrTopicCallerIdentityRequired},
		{"tier 4: admin with no owner", testkit.CoreTopicAddRequest(core.DeclareCaller(secrets.admin.Reveal()), testkit.TopicKeyPlaceholder, vals...), core.ErrTopicOwnerRequired},
	}
	for _, r := range rows {
		res, err := cliAddTO(ctx, dir, r.req)
		assertAddErrorTO(t, r.name, res, err, r.want, []string{testkit.CallerUnknownPosterID}, secrets.admin)
	}
	if _, err := os.Lstat(config.DBPath(dir)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the database exists after calls refused before the store is opened for writing (%v)", err)
	}
}

// TestTopicsOps_AddWhitespaceAndControlValuesAreKeptDistinct: a value of
// whitespace only, one with surrounding whitespace and one with an embedded
// control character other than U+0000 are accepted and stored byte for byte,
// each distinct from its trimmed form (usage counts every byte); the same
// list again is all stored.
func TestTopicsOps_AddWhitespaceAndControlValuesAreKeptDistinct(t *testing.T) {
	e := newAddEnvTO(t)
	var items [][]byte
	for _, c := range testkit.TopicAddValidValueCases() {
		items = append(items, c.Value)
		if c.Trimmed != nil {
			items = append(items, c.Trimmed)
		}
	}
	allAdded := make([]string, len(items))
	allPresent := make([]string, len(items))
	for i := range items {
		allAdded[i], allPresent[i] = core.TopicOutcomeStored, core.TopicOutcomeStored
	}
	key := testkit.TopicKeyPlaceholder
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e.runStepsTO(t, f, distinctPosterTE(t), []addStepTO{
				{"every value and trimmed form is new", key, items, true, allAdded, key, items},
				{"every one is present", key, items, false, allPresent, "", nil},
			})
		})
	}
}

// TestTopicsOps_AddTopicCapAtDefault: an owner filled to the default Topic
// cap through core add (testkit.SeedTopicsThroughCore, so every owner and
// Topic is real) has the next Topic refused with the cap's figures and no
// Topic created; adding to a Topic it has still works.
func TestTopicsOps_AddTopicCapAtDefault(t *testing.T) {
	e := newAddEnvTO(t)
	keys := testkit.TopicAddDefaultCapKeys()
	fill, over := keys[:len(keys)-1], keys[len(keys)-1]
	limit := testkit.TopicsConfigDefaults().MaxTopics
	admin := e.fx.secrets.admin.Reveal()
	seeds := testkit.TopicCoreSeedsOfKeys(fill)
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			if f.name == addFormsTO[0].name {
				testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, admin, owner, seeds)
			} else {
				testkit.SeedTopicsThroughCoreStateDir(t, e.fx.h.StateDir, e.d, admin, owner, seeds)
			}
			if got := e.usageTO(t, owner).TopicsUsed; got != limit {
				t.Fatalf("premise: the seeded owner holds %d Topics, want %d", got, limit)
			}
			e.refuseTO(t, "a Topic past the default cap", f, owner, over, [][]byte{addValueTO(0)}, core.TopicCapTopicsError(limit, limit))
			e.runStepsTO(t, f, owner, []addStepTO{
				{"an existing Topic at the cap", fill[0], [][]byte{addValueTO(1)}, false, []string{core.TopicOutcomeStored}, "", [][]byte{addValueTO(1)}},
			})
		})
	}
}

// addRaceRoundsTO is how many fresh owners each concurrency test races.
const addRaceRoundsTO = 5

// secondHandleTO opens a second store handle on the fixture's state
// directory, as a second process would hold, recorded and checked against
// SR-17.6 like the first.
func (e *addEnvTO) secondHandleTO(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(e.fx.h.StateDir)
	if err != nil {
		t.Fatalf("store.Open (second handle): %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	testkit.RecordTopicTx(t, s)
	return s
}

// addOutcomeTO is one racing call's answer.
type addOutcomeTO struct {
	res core.TopicAddResult
	err error
}

// raceTO runs reqs[0] on the fixture's handle and reqs[1] on second at once:
// both goroutines wait on one start channel, then call. Either error fails
// the test.
func (e *addEnvTO) raceTO(t *testing.T, second *store.Store, reqs [2]core.TopicAddRequest) [2]addOutcomeTO {
	t.Helper()
	stores := [2]*store.Store{e.fx.h.Store, second}
	var out [2]addOutcomeTO
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range stores {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out[i].res, out[i].err = core.TopicAdd(context.Background(), stores[i], reqs[i], core.WithTopicDeployment(e.d))
		}()
	}
	close(start)
	wg.Wait()
	for i, o := range out {
		if o.err != nil {
			t.Fatalf("racing call %d: %v", i, o.err)
		}
	}
	return out
}

// TestTopicsOps_AddTwoHandlesSameNewValue checks two stored results, one value and exact recomputed usage.
func TestTopicsOps_AddTwoHandlesSameNewValue(t *testing.T) {
	e := newAddEnvTO(t)
	second := e.secondHandleTO(t)
	key, first, shared := testkit.TopicKeyPlaceholder, addValueTO(0), addValueTO(1)
	for range addRaceRoundsTO {
		owner := distinctPosterTE(t)
		e.okTO(t, "create the Topic", addFormsTO[0], owner, key, [][]byte{first})
		out := e.raceTO(t, second, [2]core.TopicAddRequest{e.adminReqTO(owner, key, shared), e.adminReqTO(owner, key, shared)})
		for i, o := range out {
			if !slices.Equal(o.res.Outcomes, []string{core.TopicOutcomeStored}) {
				t.Errorf("call %d outcomes %v; want stored", i, o.res.Outcomes)
			}
		}
		want := store.TopicUsage{TopicsUsed: 1, ValuesUsed: 2, BytesUsed: int64(len(key) + len(first) + len(shared))}
		if got := e.usageTO(t, owner); got != want {
			t.Errorf("usage %+v, want %+v (the value stored once)", got, want)
		}
	}
}

// TestTopicsOps_AddTwoHandlesCreateTheSameTopic checks one Topic, either winning display spelling, both values and recomputed usage.
func TestTopicsOps_AddTwoHandlesCreateTheSameTopic(t *testing.T) {
	e := newAddEnvTO(t)
	second := e.secondHandleTO(t)
	set := testkit.TopicKeyFoldSets[0]
	members := [2]testkit.TopicKeyMember{set.Members[0], set.Members[1]}
	values := [2][]byte{addValueTO(0), addValueTO(1)}
	for range addRaceRoundsTO {
		owner := distinctPosterTE(t)
		out := e.raceTO(t, second, [2]core.TopicAddRequest{
			e.adminReqTO(owner, members[0].Input, values[0]), e.adminReqTO(owner, members[1].Input, values[1]),
		})
		page := e.talGet(t, owner, members[0].Input)
		if !page.Found {
			t.Fatalf("concurrent creation read: %+v", page)
		}
		stored := len(page.DisplayKey)
		if page.DisplayKey != members[0].Written && page.DisplayKey != members[1].Written {
			t.Fatalf("unexpected display key %q", page.DisplayKey)
		}
		for i, o := range out {
			if !slices.Equal(o.res.Outcomes, []string{core.TopicOutcomeStored}) {
				t.Errorf("call %d outcomes %v", i, o.res.Outcomes)
			}
		}
		want := store.TopicUsage{TopicsUsed: 1, ValuesUsed: 2, BytesUsed: int64(stored + len(values[0]) + len(values[1]))}
		if got := e.usageTO(t, owner); got != want {
			t.Errorf("usage %+v, want %+v", got, want)
		}
		res := e.okTO(t, "both values again", addFormsTO[0], owner, members[0].Input, values[:])
		if !slices.Equal(res.Outcomes, []string{core.TopicOutcomeStored, core.TopicOutcomeStored}) {
			t.Errorf("re-adding both values = %+v, want both already present in the one Topic", res)
		}
	}
}

// ---------------------------------------------------------------------------
// Get, list and owners (Epic 7: SR-1.2, SR-1.4, SR-5.9, SR-7.1 to SR-7.3,
// SR-9.1 to SR-9.5; PRD CE-2 to CE-4 at unit level)
//
// Every case runs on both core forms, for an owner caller and for admin
// targeting that owner (owners: admin only), over one enforced deployment
// seeded through core add: bot one holds one long Topic (get), bot two the
// read-order Topics (list), and further owners one Topic each (owners).
//
//   - ..._ReadPagesWalkInOrderAcrossBudgets: each operation's chain, at the
//     default k, k at 1 and at MaxK, and every budget shape (equal to the
//     population, smaller, not a multiple of k, one, above), each page's
//     size, has_more, more_beyond_budget and cursor.
//   - ..._ReadResultShapes: exactly SR-5.9's keys in order, no position,
//     timestamp, internal ID or request id; the not-found shape; the final
//     page carries no cursor.
//   - ..._ReadListUsageAndOwnersRowsMatchTheUsageRead.
//   - ..._ReadBudgetSpentCursorAnswersAnEmptyFinalPage: a cursor whose
//     delivered count equals max_total, minted through the encoder.
//   - ..._ReadCursorPagesAreOwnerScoped: a Topic number the presenter does
//     not hold reads as not found; a number it holds reads its own values.
//   - ..._ReadPageIsOneSnapshot: pages read beside a concurrent writer are
//     each a consistent state.
//   - ..._ReadEncoderKeepsMarkupLiteral: <, > and & are written as they are.
//   - ..._ReadIntentHasNoEffect.
// ---------------------------------------------------------------------------

// toOtherOwners is how many further owners the read fixture seeds.
const toOtherOwners = 3

// readEnvTO is the seeded read fixture.
type readEnvTO struct {
	*addEnvTO
	getOwner, listOwner string
	// getValues are getOwner's one Topic's values in call order; listValues
	// are listOwner's Topics' (read order, the Topic numbers 1 up).
	getValues  [][]byte
	listValues [][][]byte
	// owners is every owner holding a Topic, bytewise ascending.
	owners []string
}

func newReadEnvTO(t *testing.T) *readEnvTO {
	t.Helper()
	e := newAddEnvTO(t)
	re := &readEnvTO{addEnvTO: e, getOwner: testkit.TopicUsageBotOne.Owner, listOwner: testkit.TopicUsageBotTwo.Owner}
	admin, s := e.fx.secrets.admin.Reveal(), e.fx.h.Store
	for i := 0; i < core.DefaultK+2; i++ {
		re.getValues = append(re.getValues, addValueTO(i))
	}
	testkit.SeedTopicsThroughCore(t, s, e.d, admin, re.getOwner, []testkit.TopicCoreSeed{{Key: testkit.TopicKeyPlaceholder, Values: re.getValues}})
	var seeds []testkit.TopicCoreSeed
	next := 0
	for j, key := range testkit.TopicReadOrderKeyWritten() {
		var vals [][]byte
		for range j + 1 {
			vals = append(vals, testkit.TopicAddValueOfSize(next, testkit.TopicStoreValueMinSize))
			next++
		}
		re.listValues = append(re.listValues, vals)
		seeds = append(seeds, testkit.TopicCoreSeed{Key: key, Values: vals})
	}
	testkit.SeedTopicsThroughCore(t, s, e.d, admin, re.listOwner, seeds)
	re.owners = []string{re.getOwner, re.listOwner}
	for i, owner := range testkit.TopicOwnerIdentities(toOtherOwners) {
		var vals [][]byte
		for range i + 1 {
			vals = append(vals, testkit.TopicAddValueOfSize(next, testkit.TopicStoreValueMinSize))
			next++
		}
		testkit.SeedTopicsThroughCore(t, s, e.d, admin, owner, []testkit.TopicCoreSeed{{Key: testkit.TopicKeyPlaceholder, Values: vals}})
		re.owners = append(re.owners, owner)
	}
	slices.Sort(re.owners)
	return re
}

// readCallerTO is how a read is made: as the owner, or as admin naming it.
type readCallerTO struct {
	name  string
	admin bool
}

var readCallersTO = []readCallerTO{{"owner", false}, {"admin for the owner", true}}

// readCommonTO is the common request of c reading owner's data. A cursor
// call names no owner (the cursor does).
func (e *addEnvTO) readCommonTO(c readCallerTO, owner string, cursor bool) core.TopicRequest {
	if !c.admin {
		return core.TopicRequest{Caller: core.DeclareCaller(owner)}
	}
	r := core.TopicRequest{Caller: core.DeclareCaller(e.fx.secrets.admin.Reveal())}
	if !cursor {
		r.Owner, r.OwnerSupplied = owner, true
	}
	return r
}

// readFormTO is one core form of the three reads (and usage, to compare).
type readFormTO struct {
	name   string
	get    func(e *readEnvTO, req core.TopicGetRequest) (core.TopicGetResult, error)
	list   func(e *readEnvTO, req core.TopicListRequest) (core.TopicListResult, error)
	owners func(e *readEnvTO, req core.TopicOwnersRequest) (core.TopicOwnersResult, error)
	usage  func(e *readEnvTO, req core.TopicRequest) (core.TopicUsageResult, error)
}

var readFormsTO = []readFormTO{
	{"open store",
		func(e *readEnvTO, req core.TopicGetRequest) (core.TopicGetResult, error) {
			return core.TopicGet(context.Background(), e.fx.h.Store, req, core.WithTopicDeployment(e.d))
		},
		func(e *readEnvTO, req core.TopicListRequest) (core.TopicListResult, error) {
			return core.TopicList(context.Background(), e.fx.h.Store, req, core.WithTopicDeployment(e.d))
		},
		func(e *readEnvTO, req core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
			return core.TopicOwners(context.Background(), e.fx.h.Store, req, core.WithTopicDeployment(e.d))
		},
		func(e *readEnvTO, req core.TopicRequest) (core.TopicUsageResult, error) {
			return core.TopicUsage(context.Background(), e.fx.h.Store, req, core.WithTopicDeployment(e.d))
		}},
	{"state directory",
		func(e *readEnvTO, req core.TopicGetRequest) (core.TopicGetResult, error) {
			return core.TopicGetStateDir(context.Background(), e.fx.h.StateDir, req, core.WithTopicDeployment(e.d))
		},
		func(e *readEnvTO, req core.TopicListRequest) (core.TopicListResult, error) {
			return core.TopicListStateDir(context.Background(), e.fx.h.StateDir, req, core.WithTopicDeployment(e.d))
		},
		func(e *readEnvTO, req core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
			return core.TopicOwnersStateDir(context.Background(), e.fx.h.StateDir, req, core.WithTopicDeployment(e.d))
		},
		func(e *readEnvTO, req core.TopicRequest) (core.TopicUsageResult, error) {
			return core.TopicUsageStateDir(context.Background(), e.fx.h.StateDir, req, core.WithTopicDeployment(e.d))
		}},
}

// pageTO is one page of any of the three reads, normalised.
type pageTO struct {
	items   []string
	hasMore bool
	beyond  bool
	cursor  string
}

// readOpTO is one read operation: who it reads, what a full read holds, and
// one page call (a fresh call with pg, or the cursor pg carries).
type readOpTO struct {
	name      string
	adminOnly bool
	want      func(e *readEnvTO) []string
	call      func(t *testing.T, e *readEnvTO, f readFormTO, c readCallerTO, pg core.TopicPageParams, intent *string) pageTO
}

func (c readCallerTO) skips(op readOpTO) bool { return op.adminOnly && !c.admin }

var readOpsTO = []readOpTO{
	{"get", false,
		func(e *readEnvTO) []string {
			var out []string
			for _, v := range e.getValues {
				out = append(out, string(v))
			}
			return out
		},
		func(t *testing.T, e *readEnvTO, f readFormTO, c readCallerTO, pg core.TopicPageParams, intent *string) pageTO {
			t.Helper()
			req := core.TopicGetRequest{TopicRequest: e.readCommonTO(c, e.getOwner, pg.CursorSupplied), TopicPageParams: pg}
			if !pg.CursorSupplied {
				req.Key, req.KeySupplied = testkit.TopicKeyPlaceholder, true
			}
			if intent != nil {
				req.Intent, req.IntentSupplied = *intent, true
			}
			res, err := f.get(e, req)
			if err != nil {
				t.Fatalf("get: %v", err)
			}
			p := pageTO{hasMore: res.HasMore, beyond: res.MoreBeyondBudget, cursor: res.Cursor}
			for _, v := range res.Results {
				p.items = append(p.items, v.Value)
			}
			return p
		}},
	{"list", false,
		func(e *readEnvTO) []string { return testkit.TopicReadOrderKeyWritten() },
		func(t *testing.T, e *readEnvTO, f readFormTO, c readCallerTO, pg core.TopicPageParams, intent *string) pageTO {
			t.Helper()
			req := core.TopicListRequest{TopicRequest: e.readCommonTO(c, e.listOwner, pg.CursorSupplied), TopicPageParams: pg}
			if intent != nil {
				req.Intent, req.IntentSupplied = *intent, true
			}
			res, err := f.list(e, req)
			if err != nil {
				t.Fatalf("list: %v", err)
			}
			p := pageTO{hasMore: res.HasMore, beyond: res.MoreBeyondBudget, cursor: res.Cursor}
			for _, r := range res.Results {
				p.items = append(p.items, r.DisplayKey)
			}
			return p
		}},
	{"owners", true,
		func(e *readEnvTO) []string { return e.owners },
		func(t *testing.T, e *readEnvTO, f readFormTO, c readCallerTO, pg core.TopicPageParams, intent *string) pageTO {
			t.Helper()
			req := core.TopicOwnersRequest{TopicRequest: e.readCommonTO(c, "", true), TopicPageParams: pg}
			if intent != nil {
				req.Intent, req.IntentSupplied = *intent, true
			}
			res, err := f.owners(e, req)
			if err != nil {
				t.Fatalf("owners: %v", err)
			}
			p := pageTO{hasMore: res.HasMore, beyond: res.MoreBeyondBudget, cursor: res.Cursor}
			for _, r := range res.Results {
				p.items = append(p.items, r.Owner)
			}
			return p
		}},
}

// walkTO reads op's chain from a fresh call with pg to its last page.
func walkTO(t *testing.T, e *readEnvTO, op readOpTO, f readFormTO, c readCallerTO, pg core.TopicPageParams) []pageTO {
	t.Helper()
	limit := len(op.want(e)) + 1
	var pages []pageTO
	for p := pg; len(pages) <= limit; {
		page := op.call(t, e, f, c, p, nil)
		pages = append(pages, page)
		if !page.hasMore {
			return pages
		}
		if page.cursor == "" {
			t.Fatalf("page %d has more but no cursor", len(pages))
		}
		p = core.TopicPageParams{Cursor: page.cursor, CursorSupplied: true}
	}
	t.Fatalf("the chain does not end within %d pages", limit)
	return nil
}

// wantPagesTO is the page sizes of a chain over n items at page size k and
// budget maxTotal, and whether the last page reports more beyond the budget.
func wantPagesTO(n, k int, maxTotal int64) (sizes []int, beyond bool) {
	take := n
	if maxTotal < int64(take) {
		take = int(maxTotal)
	}
	for rem := take; rem > 0; rem -= k {
		sizes = append(sizes, min(k, rem))
	}
	return sizes, take < n
}

// TestTopicsOps_ReadPagesWalkInOrderAcrossBudgets: each operation, on both
// forms and for each caller, returns its population in read order (list in
// folded code-point order, owners in bytewise identity order), each page at
// most k long, with has_more and the cursor exactly while items remain and
// the budget allows another page, more_beyond_budget exactly when the budget
// ends the chain short.
func TestTopicsOps_ReadPagesWalkInOrderAcrossBudgets(t *testing.T) {
	e := newReadEnvTO(t)
	type budget struct {
		name     string
		k, total func(n int) int64 // 0: not supplied
	}
	fixed := func(v int64) func(int) int64 { return func(int) int64 { return v } }
	budgets := []budget{
		{"defaults", fixed(0), fixed(0)},
		{"k of one", fixed(1), fixed(0)},
		{"k at MaxK", fixed(core.MaxK), fixed(0)},
		{"max_total equals the population", fixed(3), func(n int) int64 { return int64(n) }},
		{"max_total one short of the population", fixed(3), func(n int) int64 { return int64(n - 1) }},
		{"max_total below the population, not a multiple of k", fixed(2), fixed(3)},
		{"max_total of one", fixed(3), fixed(1)},
		{"max_total above the population", fixed(2), func(n int) int64 { return int64(n + 1) }},
	}
	for _, op := range readOpsTO {
		want := op.want(e)
		for _, c := range readCallersTO {
			if c.skips(op) {
				continue
			}
			for _, f := range readFormsTO {
				for _, b := range budgets {
					t.Run(op.name+"/"+c.name+"/"+f.name+"/"+b.name, func(t *testing.T) {
						pg := core.TopicPageParams{}
						k, total := int(b.k(len(want))), b.total(len(want))
						if k > 0 {
							pg.K, pg.KSupplied = int64(k), true
						} else {
							k = core.DefaultK
						}
						if total > 0 {
							pg.MaxTotal, pg.MaxTotalSupplied = total, true
						} else {
							total = math.MaxInt64
						}
						sizes, beyond := wantPagesTO(len(want), k, total)
						pages := walkTO(t, e, op, f, c, pg)
						if len(pages) != len(sizes) {
							t.Fatalf("%d pages, want %d (sizes %v)", len(pages), len(sizes), sizes)
						}
						var got []string
						for i, p := range pages {
							last := i == len(pages)-1
							if len(p.items) != sizes[i] || p.hasMore == last || p.beyond != (last && beyond) || (p.cursor != "") != p.hasMore {
								t.Errorf("page %d = %d items, has_more %v, beyond %v, cursor %v; want %d items, has_more %v, beyond %v",
									i, len(p.items), p.hasMore, p.beyond, p.cursor != "", sizes[i], !last, last && beyond)
							}
							got = append(got, p.items...)
						}
						if wantItems := want[:min(int64(len(want)), total)]; !slices.Equal(got, wantItems) {
							t.Errorf("items differ from the first %d of the population in read order", len(wantItems))
						}
					})
				}
			}
		}
	}
}

// topKeysTO returns the keys of the JSON object raw, in written order.
func topKeysTO(t *testing.T, raw []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("first token = (%v, %v), want an object", tok, err)
	}
	var keys []string
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			t.Fatalf("key: %v", err)
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			t.Fatalf("value of %v: %v", k, err)
		}
		keys = append(keys, k.(string))
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		t.Fatalf("last token = (%v, %v), want the object's end", tok, err)
	}
	if _, err := dec.Token(); err == nil {
		t.Errorf("bytes follow the object")
	}
	return keys
}

// fieldTO returns the raw value of one top-level field of the object raw.
func fieldTO(t *testing.T, raw []byte, name string) json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return m[name]
}

// elementsTO returns the raw elements of the JSON array raw.
func elementsTO(t *testing.T, raw json.RawMessage) []json.RawMessage {
	t.Helper()
	var out []json.RawMessage
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode array: %v", err)
	}
	return out
}

func encodeResultTO(t *testing.T, r core.TopicResult) []byte {
	t.Helper()
	raw, err := core.EncodeTopicResult(r)
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	return raw
}

// TestTopicsOps_ReadResultShapes: each page's encoded keys are exactly
// SR-5.9's, in order, with `cursor` last and only on a page that has more;
// no row carries a position, timestamp, internal ID or request id; a get of a
// Topic the owner does not hold has the not-found shape.
func TestTopicsOps_ReadResultShapes(t *testing.T) {
	e := newReadEnvTO(t)
	withCursor := func(keys []string) []string { return append(slices.Clone(keys), "cursor") }
	small := core.TopicPageParams{K: 1, KSupplied: true}
	for _, c := range readCallersTO {
		for _, f := range readFormsTO {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				// get: a first page with more, the last page, not found.
				first := core.TopicGetRequest{TopicRequest: e.readCommonTO(c, e.getOwner, false), TopicPageParams: small, Key: testkit.TopicKeyPlaceholder, KeySupplied: true}
				res, err := f.get(e, first)
				if err != nil || !res.HasMore {
					t.Fatalf("get: %+v, %v", res, err)
				}
				raw := encodeResultTO(t, res)
				if got := topKeysTO(t, raw); !slices.Equal(got, withCursor(testkit.TopicGetResultKeys)) {
					t.Errorf("get page keys = %v, want %v", got, withCursor(testkit.TopicGetResultKeys))
				}
				for _, el := range elementsTO(t, fieldTO(t, raw, "results")) {
					if got := topKeysTO(t, el); !slices.Equal(got, testkit.TopicGetValueKeys) {
						t.Errorf("get value keys = %v, want %v", got, testkit.TopicGetValueKeys)
					}
				}
				if string(fieldTO(t, raw, "aliases")) != "[]" {
					t.Errorf("aliases = %s, want []", fieldTO(t, raw, "aliases"))
				}
				whole := first
				whole.TopicPageParams = core.TopicPageParams{K: core.MaxK, KSupplied: true}
				if res, err = f.get(e, whole); err != nil || res.HasMore {
					t.Fatalf("get of the whole: %+v, %v", res, err)
				}
				if got := topKeysTO(t, encodeResultTO(t, res)); !slices.Equal(got, testkit.TopicGetResultKeys) {
					t.Errorf("get final page keys = %v, want %v", got, testkit.TopicGetResultKeys)
				}
				missing := core.TopicGetRequest{TopicRequest: e.readCommonTO(c, e.listOwner, false), Key: testkit.TopicKeyPlaceholder, KeySupplied: true}
				if res, err = f.get(e, missing); err != nil || res.Found {
					t.Fatalf("get of a Topic the owner does not hold: %+v, %v", res, err)
				}
				if got := topKeysTO(t, encodeResultTO(t, res)); !slices.Equal(got, testkit.TopicGetNotFoundKeys) {
					t.Errorf("not-found keys = %v, want %v", got, testkit.TopicGetNotFoundKeys)
				}

				// list.
				lres, err := f.list(e, core.TopicListRequest{TopicRequest: e.readCommonTO(c, e.listOwner, false), TopicPageParams: small})
				if err != nil || !lres.HasMore {
					t.Fatalf("list: %+v, %v", lres, err)
				}
				raw = encodeResultTO(t, lres)
				if got := topKeysTO(t, raw); !slices.Equal(got, withCursor(testkit.TopicListResultKeys)) {
					t.Errorf("list page keys = %v, want %v", got, withCursor(testkit.TopicListResultKeys))
				}
				if got := topKeysTO(t, fieldTO(t, raw, "usage")); !slices.Equal(got, testkit.TopicUsageResultKeys) {
					t.Errorf("list usage keys = %v, want %v", got, testkit.TopicUsageResultKeys)
				}
				for _, el := range elementsTO(t, fieldTO(t, raw, "results")) {
					if got := topKeysTO(t, el); !slices.Equal(got, testkit.TopicListRowKeys) {
						t.Errorf("list row keys = %v, want %v", got, testkit.TopicListRowKeys)
					}
				}
				if lres, err = f.list(e, core.TopicListRequest{TopicRequest: e.readCommonTO(c, e.listOwner, false)}); err != nil || lres.HasMore {
					t.Fatalf("list of the whole: %+v, %v", lres, err)
				}
				if got := topKeysTO(t, encodeResultTO(t, lres)); !slices.Equal(got, testkit.TopicListResultKeys) {
					t.Errorf("list final page keys = %v, want %v", got, testkit.TopicListResultKeys)
				}
				if !c.admin {
					return
				}

				// owners (admin only).
				ores, err := f.owners(e, core.TopicOwnersRequest{TopicRequest: e.readCommonTO(c, "", true), TopicPageParams: small})
				if err != nil || !ores.HasMore {
					t.Fatalf("owners: %+v, %v", ores, err)
				}
				raw = encodeResultTO(t, ores)
				if got := topKeysTO(t, raw); !slices.Equal(got, withCursor(testkit.TopicOwnersResultKeys)) {
					t.Errorf("owners page keys = %v, want %v", got, withCursor(testkit.TopicOwnersResultKeys))
				}
				for _, el := range elementsTO(t, fieldTO(t, raw, "results")) {
					if got := topKeysTO(t, el); !slices.Equal(got, testkit.TopicOwnerRowKeys) {
						t.Errorf("owners row keys = %v, want %v", got, testkit.TopicOwnerRowKeys)
					}
				}
				if ores, err = f.owners(e, core.TopicOwnersRequest{TopicRequest: e.readCommonTO(c, "", true)}); err != nil || ores.HasMore {
					t.Fatalf("owners of the whole: %+v, %v", ores, err)
				}
				if got := topKeysTO(t, encodeResultTO(t, ores)); !slices.Equal(got, testkit.TopicOwnersResultKeys) {
					t.Errorf("owners final page keys = %v, want %v", got, testkit.TopicOwnersResultKeys)
				}
			})
		}
	}
}

// TestTopicsOps_ReadListUsageAndOwnersRowsMatchTheUsageRead: every list page's
// `usage` is exactly what the usage read returns for the acting owner (the
// caller itself, or admin's target), the Topic rows carry their value counts
// and no alias, and each owners row is that owner's usage figures.
func TestTopicsOps_ReadListUsageAndOwnersRowsMatchTheUsageRead(t *testing.T) {
	e := newReadEnvTO(t)
	for _, c := range readCallersTO {
		for _, f := range readFormsTO {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				want, err := f.usage(e, e.readCommonTO(c, e.listOwner, false))
				if err != nil {
					t.Fatalf("usage: %v", err)
				}
				res, err := f.list(e, core.TopicListRequest{TopicRequest: e.readCommonTO(c, e.listOwner, false), TopicPageParams: core.TopicPageParams{K: 1, KSupplied: true}})
				if err != nil || res.Usage != want {
					t.Fatalf("first page usage = %+v (%v), want %+v", res.Usage, err, want)
				}
				// A cursor page repeats the usage.
				next, err := f.list(e, core.TopicListRequest{TopicRequest: e.readCommonTO(c, e.listOwner, true), TopicPageParams: core.TopicPageParams{Cursor: res.Cursor, CursorSupplied: true}})
				if err != nil || next.Usage != want {
					t.Errorf("cursor page usage = %+v (%v), want %+v", next.Usage, err, want)
				}
				all, err := f.list(e, core.TopicListRequest{TopicRequest: e.readCommonTO(c, e.listOwner, false)})
				if err != nil || len(all.Results) != len(e.listValues) {
					t.Fatalf("list: %+v, %v", all, err)
				}
				for i, row := range all.Results {
					if row.Values != int64(len(e.listValues[i])) || row.Aliases == nil || len(row.Aliases) != 0 {
						t.Errorf("row %d = %+v, want %d values and an empty alias list", i, row, len(e.listValues[i]))
					}
				}
				if !c.admin {
					return
				}
				owners, err := f.owners(e, core.TopicOwnersRequest{TopicRequest: e.readCommonTO(c, "", true)})
				if err != nil || len(owners.Results) != len(e.owners) {
					t.Fatalf("owners: %+v, %v", owners, err)
				}
				for i, row := range owners.Results {
					u, err := f.usage(e, e.readCommonTO(c, e.owners[i], false))
					if err != nil || row != (core.TopicOwnerRow{Owner: e.owners[i], Topics: u.TopicsUsed, ValuesUsed: u.ValuesUsed, BytesUsed: u.BytesUsed}) {
						t.Errorf("owners row %d = %+v, want %s's usage %+v (%v)", i, row, e.owners[i], u, err)
					}
				}
			})
		}
	}
}

// mintTO encodes a Topic cursor of op for c over e: bound to the owner
// caller, or to admin (with the target for get and list), delivered equal to
// max_total, positioned after the first item (items remain) or after the last
// (none remain).
func mintTO(t *testing.T, e *readEnvTO, op string, c readCallerTO, remaining bool) string {
	t.Helper()
	const k, budget = 1, 2
	bind := func(owner string) core.TopicCursorBinding {
		if !c.admin {
			return core.TopicCursorBinding{Owner: owner}
		}
		return core.TopicCursorBinding{Admin: true, Target: owner}
	}
	var tok string
	var err error
	switch op {
	case "get":
		// The long Topic is the owner's Topic number 1; positions run from 0.
		after := int64(math.MaxInt64)
		if remaining {
			after = 0
		}
		tok, err = core.EncodeTopicGetCursor(&core.TopicGetCursor{TopicCursorBinding: bind(e.getOwner), TopicNumber: 1, K: k, MaxTotal: budget, Delivered: budget, AfterPosition: after})
	case "list":
		folded := testkit.TopicReadOrderKeys
		after := folded[len(folded)-1].Folded
		if remaining {
			after = folded[0].Folded
		}
		tok, err = core.EncodeTopicListCursor(&core.TopicListCursor{TopicCursorBinding: bind(e.listOwner), K: k, MaxTotal: budget, Delivered: budget, AfterKey: after})
	default:
		after := e.owners[len(e.owners)-1]
		if remaining {
			after = e.owners[0]
		}
		tok, err = core.EncodeTopicOwnersCursor(&core.TopicOwnersCursor{TopicCursorBinding: core.TopicCursorBinding{Admin: true}, K: k, MaxTotal: budget, Delivered: budget, AfterOwner: after})
	}
	if err != nil {
		t.Fatalf("mint a %s cursor: %v", op, err)
	}
	return tok
}

// TestTopicsOps_ReadBudgetSpentCursorAnswersAnEmptyFinalPage: a cursor whose
// delivered count equals its max_total is consistent: it answers an empty
// final page, with no cursor, more_beyond_budget true exactly when items
// remain after its position.
func TestTopicsOps_ReadBudgetSpentCursorAnswersAnEmptyFinalPage(t *testing.T) {
	e := newReadEnvTO(t)
	for _, op := range readOpsTO {
		for _, c := range readCallersTO {
			if c.skips(op) {
				continue
			}
			for _, f := range readFormsTO {
				for _, remaining := range []bool{true, false} {
					t.Run(op.name+"/"+c.name+"/"+f.name, func(t *testing.T) {
						pg := core.TopicPageParams{Cursor: mintTO(t, e, op.name, c, remaining), CursorSupplied: true}
						p := op.call(t, e, f, c, pg, nil)
						if len(p.items) != 0 || p.hasMore || p.cursor != "" || p.beyond != remaining {
							t.Errorf("page = %+v, want empty, no more, no cursor, beyond %v", p, remaining)
						}
					})
				}
			}
		}
	}
}

// TestTopicsOps_ReadCursorPagesAreOwnerScoped: a get cursor is scoped to its
// owner on every page. A Topic number the presenter does not hold reads as
// not found whatever another owner holds under it; a number it holds reads
// its own values, never another owner's under the same number.
func TestTopicsOps_ReadCursorPagesAreOwnerScoped(t *testing.T) {
	e := newReadEnvTO(t)
	last := len(e.listValues)
	lastValues := e.listValues[last-1]
	// getOwner holds only Topic number 1, with many values; listOwner holds
	// numbers 1 to last, the last with several.
	mint := func(c readCallerTO, owner string, number int64) string {
		b := core.TopicCursorBinding{Owner: owner}
		if c.admin {
			b = core.TopicCursorBinding{Admin: true, Target: owner}
		}
		tok, err := core.EncodeTopicGetCursor(&core.TopicGetCursor{TopicCursorBinding: b, TopicNumber: number, K: core.MaxK, MaxTotal: math.MaxInt64, Delivered: 1})
		if err != nil {
			t.Fatalf("mint: %v", err)
		}
		return tok
	}
	for _, c := range readCallersTO {
		for _, f := range readFormsTO {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				read := func(owner string, number int64) core.TopicGetResult {
					req := core.TopicGetRequest{
						TopicRequest:    e.readCommonTO(c, owner, true),
						TopicPageParams: core.TopicPageParams{Cursor: mint(c, owner, number), CursorSupplied: true},
					}
					res, err := f.get(e, req)
					if err != nil {
						t.Fatalf("get: %v", err)
					}
					return res
				}
				if res := read(e.getOwner, int64(last)); res.Found || len(res.Results) != 0 || res.HasMore || res.Cursor != "" {
					t.Errorf("a number the owner does not hold = %+v, want the not-found page", res)
				}
				res := read(e.listOwner, int64(last))
				if !res.Found || len(res.Results) != len(lastValues)-1 {
					t.Fatalf("the owner's own Topic = %+v, want its %d later values", res, len(lastValues)-1)
				}
				for i, v := range res.Results {
					if v.Value != string(lastValues[i+1]) {
						t.Errorf("value %d is not the owner's own", i)
					}
				}
				if res := read(e.listOwner, 1); !res.Found || len(res.Results) != 0 {
					t.Errorf("the owner's Topic 1 = %+v, want found, nothing after its first value, not the other owner's Topic 1", res)
				}
			})
		}
	}
}

// TestTopicsOps_ReadPageIsOneSnapshot: pages read beside a concurrent writer
// are each one consistent state: a get page is a gap-free prefix of the
// values in the order they were added, and a list page's Topic counts and
// values sum to the same page's usage. No sleeps: the reader starts once the
// writer's first add has returned, and stops the writer when it is done.
func TestTopicsOps_ReadPageIsOneSnapshot(t *testing.T) {
	const reads, writes = 40, 200
	e := newReadEnvTO(t)
	admin, s := e.fx.secrets.admin.Reveal(), e.fx.h.Store
	keys := testkit.TopicAddKeys(writes)
	// Fit the entire bounded writer fixture rather than rely on the reader
	// finishing before default caps are reached on a particular schedule.
	caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxTopics, int64(writes+len(e.listValues)))
	options := []core.TopicOption{core.WithTopicDeployment(e.d), core.WithTopicsConfig(caps.Config())}
	stop, started := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < writes; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for _, w := range []struct {
				owner, key string
				v          []byte
			}{
				{e.getOwner, testkit.TopicKeyPlaceholder, addValueTO(len(e.getValues) + i)},
				{e.listOwner, keys[i], addValueTO(len(e.getValues) + writes + i)},
			} {
				req := testkit.CoreTopicAddRequest(core.DeclareCaller(admin), w.key, w.v)
				req.Owner, req.OwnerSupplied = w.owner, true
				if _, err := core.TopicAdd(context.Background(), s, req, options...); err != nil {
					t.Errorf("concurrent add: %v", err)
					return
				}
			}
			if i == 0 {
				close(started)
			}
		}
	}()
	defer func() { close(stop); wg.Wait() }()
	<-started

	all := core.TopicPageParams{K: core.MaxK, KSupplied: true}
	admin1 := readCallerTO{"admin for the owner", true}
	for i := 0; i < reads; i++ {
		got, err := core.TopicGet(context.Background(), s, core.TopicGetRequest{
			TopicRequest: e.readCommonTO(admin1, e.getOwner, false), TopicPageParams: all,
			Key: testkit.TopicKeyPlaceholder, KeySupplied: true,
		}, options...)
		if err != nil || !got.Found || len(got.Results) < len(e.getValues) {
			t.Fatalf("get: %+v, %v", got, err)
		}
		for j, v := range got.Results {
			// The seeded values are the first len(getValues) of addValueTO's
			// sequence and the writer continues it.
			if v.Value != string(addValueTO(j)) {
				t.Fatalf("get read %d, position %d is not the %d-th value added (a gap or a torn page)", len(got.Results), j, j)
			}
		}

		page, err := core.TopicList(context.Background(), s, core.TopicListRequest{
			TopicRequest: e.readCommonTO(admin1, e.listOwner, false), TopicPageParams: all,
		}, options...)
		if err != nil || page.HasMore {
			t.Fatalf("list: %+v, %v", page, err)
		}
		var values int64
		for _, r := range page.Results {
			values += r.Values
		}
		if int64(len(page.Results)) != page.Usage.TopicsUsed || values != page.Usage.ValuesUsed {
			t.Fatalf("list page holds %d Topics of %d values, its usage says %d and %d (a torn page)",
				len(page.Results), values, page.Usage.TopicsUsed, page.Usage.ValuesUsed)
		}
	}
}

// TestTopicsOps_ReadEncoderKeepsMarkupLiteral: <, > and & in a Topic's key and
// value are written as they are, never as <, > or &, and the
// value reads back byte for byte.
func TestTopicsOps_ReadEncoderKeepsMarkupLiteral(t *testing.T) {
	e := newReadEnvTO(t)
	owner := distinctPosterTE(t)
	testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner,
		[]testkit.TopicCoreSeed{{Key: testkit.TopicMarkupKey, Values: [][]byte{[]byte(testkit.TopicMarkupValue)}}})
	for _, f := range readFormsTO {
		t.Run(f.name, func(t *testing.T) {
			common := e.readCommonTO(readCallersTO[1], owner, false)
			get, err := f.get(e, core.TopicGetRequest{TopicRequest: common, Key: testkit.TopicMarkupKey, KeySupplied: true})
			if err != nil || !get.Found {
				t.Fatalf("get: %+v, %v", get, err)
			}
			list, err := f.list(e, core.TopicListRequest{TopicRequest: common})
			if err != nil || len(list.Results) != 1 {
				t.Fatalf("list: %+v, %v", list, err)
			}
			for what, raw := range map[string][]byte{"get": encodeResultTO(t, get), "list": encodeResultTO(t, list)} {
				for _, r := range "<>&" {
					// The escape Go's encoder writes by default: a backslash,
					// u and the four-digit code point.
					escaped := fmt.Sprintf("%cu%04x", '\\', r)
					if bytes.Contains(raw, []byte(escaped)) {
						t.Errorf("%s result escapes markup as %s", what, escaped)
					}
				}
				if !bytes.Contains(raw, []byte(testkit.TopicMarkupKey)) {
					t.Errorf("%s result lacks the display key literally", what)
				}
			}
			if raw := encodeResultTO(t, get); !bytes.Contains(raw, []byte(testkit.TopicMarkupValue)) {
				t.Errorf("get result lacks the value literally")
			}
			var back struct{ Results []struct{ Value string } }
			if err := json.Unmarshal(encodeResultTO(t, get), &back); err != nil || len(back.Results) != 1 || back.Results[0].Value != testkit.TopicMarkupValue {
				t.Errorf("the value does not read back byte for byte: %+v (%v)", back, err)
			}
		})
	}
}

// TestTopicsOps_ReadIntentHasNoEffect: `intent` supplied, supplied empty or
// absent gives byte-identical first pages.
func TestTopicsOps_ReadIntentHasNoEffect(t *testing.T) {
	e := newReadEnvTO(t)
	intents := map[string]*string{"absent": nil, "empty": new(string), "set": ptrTO(testkit.TopicKeyPlaceholder)}
	pg := core.TopicPageParams{K: 2, KSupplied: true}
	for _, op := range readOpsTO {
		for _, c := range readCallersTO {
			if c.skips(op) {
				continue
			}
			for _, f := range readFormsTO {
				t.Run(op.name+"/"+c.name+"/"+f.name, func(t *testing.T) {
					base := op.call(t, e, f, c, pg, nil)
					for name, in := range intents {
						got := op.call(t, e, f, c, pg, in)
						if !slices.Equal(got.items, base.items) || got.hasMore != base.hasMore || got.beyond != base.beyond || (got.cursor == "") != (base.cursor == "") {
							t.Errorf("intent %s: page %+v, want %+v", name, got, base)
						}
					}
				})
			}
		}
	}
}

func ptrTO(s string) *string { return &s }

// ---------------------------------------------------------------------------
// Remove and delete (SR-1.3, SR-1.4, SR-5.1, SR-5.2, SR-5.4, SR-5.5, SR-7).
// ---------------------------------------------------------------------------

// rmFormTO is one core form of remove and delete, paired by index with
// addFormsTO: serve's open-store form and the CLI's state-directory form.
type rmFormTO struct {
	name   string
	remove func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicRemoveRequest, opts ...core.TopicOption) (core.TopicRemoveResult, error)
	del    func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicDeleteRequest, opts ...core.TopicOption) (core.TopicDeleteResult, error)
}

var rmFormsTO = []rmFormTO{
	{"open store",
		func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicRemoveRequest, opts ...core.TopicOption) (core.TopicRemoveResult, error) {
			return core.TopicRemove(ctx, fx.h.Store, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
		},
		func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicDeleteRequest, opts ...core.TopicOption) (core.TopicDeleteResult, error) {
			return core.TopicDelete(ctx, fx.h.Store, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
		}},
	{"state directory",
		func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicRemoveRequest, opts ...core.TopicOption) (core.TopicRemoveResult, error) {
			return core.TopicRemoveStateDir(ctx, fx.h.StateDir, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
		},
		func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicDeleteRequest, opts ...core.TopicOption) (core.TopicDeleteResult, error) {
			return core.TopicDeleteStateDir(ctx, fx.h.StateDir, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
		}},
}

// rmRemoveReqTO and rmDeleteReqTO are a remove and a delete by admin for owner.
func (e *addEnvTO) rmRemoveReqTO(owner, key string, items ...[]byte) core.TopicRemoveRequest {
	req := testkit.CoreTopicRemoveRequest(core.DeclareCaller(e.fx.secrets.admin.Reveal()), key, items...)
	req.Owner, req.OwnerSupplied = owner, true
	return req
}

func (e *addEnvTO) rmDeleteReqTO(owner, key string) core.TopicDeleteRequest {
	req := testkit.CoreTopicDeleteRequest(core.DeclareCaller(e.fx.secrets.admin.Reveal()), key)
	req.Owner, req.OwnerSupplied = owner, true
	return req
}

// rmSeedTO adds items under key for owner through core add, as every seed.
func (e *addEnvTO) rmSeedTO(t *testing.T, owner, key string, items ...[]byte) {
	t.Helper()
	res := e.okTO(t, "seed", addFormsTO[0], owner, key, items)
	if len(res.Outcomes) == 0 {
		t.Fatalf("premise: the seed add did not create the Topic: %+v", res)
	}
}

// rmUsageWantTO is the usage of one Topic created as keyWritten that holds
// values.
func rmUsageWantTO(keyWritten string, values ...[]byte) store.TopicUsage {
	u := store.TopicUsage{TopicsUsed: 1, ValuesUsed: int64(len(values)), BytesUsed: int64(len(keyWritten))}
	for _, v := range values {
		u.BytesUsed += int64(len(v))
	}
	return u
}

// rmWantRemoveTO checks a remove's result and that it holds no other error.
func rmWantRemoveTO(t *testing.T, what string, res core.TopicRemoveResult, err error, outcomes ...string) {
	t.Helper()
	if err != nil || !slices.Equal(res.Outcomes, outcomes) {
		t.Fatalf("%s: (%+v, %v), want outcomes %v", what, res, err, outcomes)
	}
}

// TestTopicsOps_RemoveMatchesExactBytesAndReportsEachPosition checks not_stored at every position and independent exact-byte effects.
func TestTopicsOps_RemoveMatchesExactBytesAndReportsEachPosition(t *testing.T) {
	e := newAddEnvTO(t)
	first, second, third := []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond), []byte(testkit.TopicAddValueThird)
	spaced := append(slices.Clone(second), ' ')
	upper := []byte(strings.ToUpper(testkit.TopicAddValueFirst))
	if bytes.Equal(upper, first) {
		t.Fatalf("premise: the upper-cased value equals the value")
	}
	missing := addValueTO(9)
	key, other := testkit.TopicKeyAccented, testkit.TopicKeyAccentedDecomposed
	for i, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, key, first, second, third, spaced)
			if got, want := e.usageTO(t, owner), rmUsageWantTO(key, first, second, third, spaced); got != want {
				t.Fatalf("premise: usage %+v, want %+v", got, want)
			}
			res, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, other, second, missing, second, upper))
			rmWantRemoveTO(t, "remove through a fold-equal key", res, err, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored)
			if got, want := e.usageTO(t, owner), rmUsageWantTO(key, first, third, spaced); got != want {
				t.Errorf("usage %+v after the remove, want %+v", got, want)
			}
			// Nothing matches: nothing changes.
			res, err = f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, second, upper, missing))
			rmWantRemoveTO(t, "remove of values the Topic does not hold", res, err, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored)
			if got, want := e.usageTO(t, owner), rmUsageWantTO(key, first, third, spaced); got != want {
				t.Errorf("usage %+v after a remove matching nothing, want %+v", got, want)
			}
			add := e.okTO(t, "re-add", addFormsTO[i], owner, key, [][]byte{second, spaced, first})
			if !slices.Equal(add.Outcomes, []string{core.TopicOutcomeStored, core.TopicOutcomeStored, core.TopicOutcomeStored}) {
				t.Errorf("re-add: %+v, want stored at all three positions", add)
			}
			if got, want := e.usageTO(t, owner), rmUsageWantTO(key, first, second, third, spaced); got != want {
				t.Errorf("usage %+v after the re-add, want %+v", got, want)
			}
		})
	}
}

// TestTopicsOps_RemoveOfTheLastValueDeletesTheTopic: removing every live
// value (in one call or over several) deletes the Topic in the same commit.
// Each outcome is not_stored, usage drops to nothing, and the key is free.
// The next add creates a new Topic and keeps the new written form of the key
// (SR-3.3). A later remove still reports not_stored.
func TestTopicsOps_RemoveOfTheLastValueDeletesTheTopic(t *testing.T) {
	e := newAddEnvTO(t)
	first, second := []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond)
	key, rewritten := testkit.TopicKeyAccented, testkit.TopicKeyAccentedDecomposed
	for i, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			other := distinctPosterTE(t)
			e.rmSeedTO(t, owner, key, first, second)
			e.rmSeedTO(t, other, key, first, second)

			res, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, first))
			rmWantRemoveTO(t, "remove one of two", res, err, core.TopicOutcomeNotStored)
			res, err = f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, second, second, first))
			rmWantRemoveTO(t, "remove the last value, with a repeat and an absent value", res, err, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored)
			if got := e.usageTO(t, owner); got != (store.TopicUsage{}) {
				t.Errorf("usage %+v after the Topic's last value went, want none", got)
			}
			res, err = f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, second))
			rmWantRemoveTO(t, "remove from the deleted Topic", res, err, core.TopicOutcomeNotStored)

			// Another owner's Topic under the same key is untouched.
			if got, want := e.usageTO(t, other), rmUsageWantTO(key, first, second); got != want {
				t.Errorf("the other owner's usage %+v, want %+v", got, want)
			}

			add := e.okTO(t, "create under the freed key", addFormsTO[i], owner, rewritten, [][]byte{first})
			if len(add.Outcomes) == 0 {
				t.Errorf("add under the freed key: %+v, want stored outcomes", add)
			}
			if got, want := e.usageTO(t, owner), rmUsageWantTO(rewritten, first); got != want {
				t.Errorf("usage %+v after re-creating, want %+v (the new written form's bytes)", got, want)
			}
		})
	}
}

// TestTopicsOps_DeleteFoundMissingAndTwice checks state absent for existing and missing keys, repeated deletes, zero usage and key reuse.
func TestTopicsOps_DeleteFoundMissingAndTwice(t *testing.T) {
	e := newAddEnvTO(t)
	vals := [][]byte{[]byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond), []byte(testkit.TopicAddValueThird)}
	key, folded := testkit.TopicKeyAccented, testkit.TopicKeyAccentedDecomposed
	for i, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner, other := distinctPosterTE(t), distinctPosterTE(t)
			e.rmSeedTO(t, owner, key, vals...)
			e.rmSeedTO(t, other, key, vals...)
			// Remove one value first; delete must leave no remaining usage.
			if _, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, vals[0])); err != nil {
				t.Fatalf("premise: remove: %v", err)
			}
			res, err := f.del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, folded))
			if err != nil || res != (core.TopicDeleteResult{State: core.TopicStateAbsent}) {
				t.Fatalf("delete: (%+v, %v), want state absent", res, err)
			}
			if got := e.usageTO(t, owner); got != (store.TopicUsage{}) {
				t.Errorf("usage %+v after delete, want none", got)
			}
			for _, k := range []string{key, folded, testkit.TopicKeyPlaceholder} {
				res, err = f.del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, k))
				if err != nil || res != (core.TopicDeleteResult{State: core.TopicStateAbsent}) {
					t.Errorf("delete of %q again: (%+v, %v), want state absent", k, res, err)
				}
			}
			res, err = f.del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(distinctPosterTE(t), key))
			if err != nil || res != (core.TopicDeleteResult{State: core.TopicStateAbsent}) {
				t.Errorf("delete for an owner with no record: (%+v, %v), want state absent", res, err)
			}
			if got, want := e.usageTO(t, other), rmUsageWantTO(key, vals...); got != want {
				t.Errorf("the other owner's usage %+v, want %+v", got, want)
			}
			if add := e.okTO(t, "create under the deleted key", addFormsTO[i], owner, folded, [][]byte{vals[0]}); len(add.Outcomes) == 0 {
				t.Errorf("add under the deleted key: %+v, want stored outcomes", add)
			}
			if got, want := e.usageTO(t, owner), rmUsageWantTO(folded, vals[0]); got != want {
				t.Errorf("usage %+v after re-creating, want %+v", got, want)
			}
		})
	}
}

// TestTopicsOps_RemoveAndDeleteResultShapes checks only outcomes for remove and state for delete, including missing targets.
func TestTopicsOps_RemoveAndDeleteResultShapes(t *testing.T) {
	e := newAddEnvTO(t)
	first, second := []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond)
	enc := func(t *testing.T, r core.TopicResult) string {
		t.Helper()
		raw, err := core.EncodeTopicResult(r)
		if err != nil {
			t.Fatalf("EncodeTopicResult: %v", err)
		}
		var buf bytes.Buffer
		if err := json.Compact(&buf, raw); err != nil {
			t.Fatalf("compact %s: %v", raw, err)
		}
		return buf.String()
	}
	for _, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner, key := distinctPosterTE(t), testkit.TopicKeyPlaceholder
			e.rmSeedTO(t, owner, key, first, second)
			ctx := context.Background()
			rm, err := f.remove(ctx, e.fx, e.d, e.rmRemoveReqTO(owner, key, first, first))
			if err != nil {
				t.Fatalf("remove: %v", err)
			}
			if got, want := enc(t, rm), `{"outcomes":["not_stored","not_stored"]}`; got != want {
				t.Errorf("remove result %s, want %s", got, want)
			}
			rm, err = f.remove(ctx, e.fx, e.d, e.rmRemoveReqTO(owner, key, second))
			if err != nil {
				t.Fatalf("remove: %v", err)
			}
			if got, want := enc(t, rm), `{"outcomes":["not_stored"]}`; got != want {
				t.Errorf("last-value remove result %s, want %s", got, want)
			}
			rm, err = f.remove(ctx, e.fx, e.d, e.rmRemoveReqTO(owner, key, first, second))
			if err != nil {
				t.Fatalf("remove: %v", err)
			}
			if got, want := enc(t, rm), `{"outcomes":["not_stored","not_stored"]}`; got != want {
				t.Errorf("remove result for a missing key %s, want %s", got, want)
			}
			e.rmSeedTO(t, owner, key, first, second)
			del, err := f.del(ctx, e.fx, e.d, e.rmDeleteReqTO(owner, key))
			if err != nil {
				t.Fatalf("delete: %v", err)
			}
			if got, want := enc(t, del), `{"state":"absent"}`; got != want {
				t.Errorf("delete result %s, want %s", got, want)
			}
			del, err = f.del(ctx, e.fx, e.d, e.rmDeleteReqTO(owner, key))
			if err != nil {
				t.Fatalf("delete: %v", err)
			}
			if got, want := enc(t, del), `{"state":"absent"}`; got != want {
				t.Errorf("delete result for a missing key %s, want %s", got, want)
			}
		})
	}
}

// TestTopicsOps_RemoveAndDeleteIntentHasNoEffect: `intent` supplied, empty or
// absent gives the same result and the same change for both operations.
func TestTopicsOps_RemoveAndDeleteIntentHasNoEffect(t *testing.T) {
	e := newAddEnvTO(t)
	first, second := []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond)
	variants := []struct {
		name     string
		intent   string
		supplied bool
	}{{"absent", "", false}, {"empty", "", true}, {"given", distinctTE(t), true}}
	for _, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			var firstRemove, firstDelete []byte
			for _, v := range variants {
				owner, key := distinctPosterTE(t), testkit.TopicKeyPlaceholder
				e.rmSeedTO(t, owner, key, first, second)
				rreq := e.rmRemoveReqTO(owner, key, first, first)
				rreq.Intent, rreq.IntentSupplied = v.intent, v.supplied
				rres, err := f.remove(context.Background(), e.fx, e.d, rreq)
				if err != nil {
					t.Fatalf("%s: remove: %v", v.name, err)
				}
				raw, _ := core.EncodeTopicResult(rres)
				if firstRemove == nil {
					firstRemove = raw
				} else if !bytes.Equal(raw, firstRemove) {
					t.Errorf("%s: remove result %s, want %s as with intent absent", v.name, raw, firstRemove)
				}
				if got, want := e.usageTO(t, owner), rmUsageWantTO(key, second); got != want {
					t.Errorf("%s: usage %+v after remove, want %+v", v.name, got, want)
				}
				dreq := e.rmDeleteReqTO(owner, key)
				dreq.Intent, dreq.IntentSupplied = v.intent, v.supplied
				dres, err := f.del(context.Background(), e.fx, e.d, dreq)
				if err != nil {
					t.Fatalf("%s: delete: %v", v.name, err)
				}
				raw, _ = core.EncodeTopicResult(dres)
				if firstDelete == nil {
					firstDelete = raw
				} else if !bytes.Equal(raw, firstDelete) {
					t.Errorf("%s: delete result %s, want %s as with intent absent", v.name, raw, firstDelete)
				}
				if got := e.usageTO(t, owner); got != (store.TopicUsage{}) {
					t.Errorf("%s: usage %+v after delete, want none", v.name, got)
				}
			}
		})
	}
}

// TestTopicsOps_RemovePerCallLimitIsTheOnlyLimit: the per-call limit applies
// to remove as to add (one byte over is refused at tier 7 with the true
// total, before any change; exactly the limit, duplicates counted, is taken),
// and no cap does: an owner at every lowered cap still removes and deletes.
func TestTopicsOps_RemovePerCallLimitIsTheOnlyLimit(t *testing.T) {
	e := newAddEnvTO(t)
	lim := testkit.TopicAddCallLimitCases()
	key := testkit.TopicKeyPlaceholder
	for i, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, key, lim.Distinct...)
			before := e.usageTO(t, owner)
			res, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, lim.OverByOne...))
			want := core.TopicValuesOverCallLimitError(lim.OverByOneTotal)
			if err == nil || !errors.Is(err, want) || err.Error() != want.Error() {
				t.Fatalf("one byte over: (%+v, %v), want exactly %q", res, err, want.Error())
			}
			if tier, _ := core.TopicErrorTier(err); tier != want.Tier() {
				t.Errorf("tier %d, want %d", tier, want.Tier())
			}
			if got := e.usageTO(t, owner); got != before {
				t.Errorf("usage %+v after the refusal, want %+v", got, before)
			}
			// Every cap lowered to what the owner already holds or below.
			caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxTopics, 1).
				With(testkit.TopicsConfigKeyMaxValues, 1)
			res, err = f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, lim.Distinct...), capOptTO(caps))
			if err != nil || len(res.Outcomes) != len(lim.Distinct) {
				t.Fatalf("exactly the limit under lowered caps: (%d outcomes, %v), want every value not stored", len(res.Outcomes), err)
			}
			for _, o := range res.Outcomes {
				if o != core.TopicOutcomeNotStored {
					t.Fatalf("outcome %q, want %q at every position", o, core.TopicOutcomeNotStored)
				}
			}
			e.rmSeedTO(t, owner, key, lim.Distinct[0])
			dres, err := rmFormsTO[i].del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, key), capOptTO(caps))
			if err != nil || dres != (core.TopicDeleteResult{State: core.TopicStateAbsent}) {
				t.Errorf("delete under lowered caps: (%+v, %v), want state absent", dres, err)
			}
		})
	}
}

// All core merge calls use a fresh per-call deadline, including subtests.
func mergeCallTO(t *testing.T, e *addEnvTO, form int, req core.TopicMergeRequest, opts ...core.TopicOption) (core.TopicMergeResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	opts = append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)
	if form == 0 {
		return core.TopicMerge(ctx, e.fx.h.Store, req, opts...)
	}
	return core.TopicMergeStateDir(ctx, e.fx.h.StateDir, req, opts...)
}

func mergeSeedTO(t *testing.T, e *addEnvTO, owner string, into, from [][]byte) {
	t.Helper()
	testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner, []testkit.TopicCoreSeed{
		{Key: testkit.TopicStoreKeys[0].Written, Values: into},
		{Key: testkit.TopicStoreKeys[1].Written, Values: from},
	})
	for i, alias := range []string{testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara} {
		req := testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), testkit.TopicStoreKeys[i].Written, alias)
		if _, err := core.TopicAliasAdd(context.Background(), e.fx.h.Store, req, core.WithTopicDeployment(e.d)); err != nil {
			t.Fatal(err)
		}
	}
}

func mergeGetTO(t *testing.T, e *addEnvTO, owner, key string) core.TopicGetResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	r, err := core.TopicGet(ctx, e.fx.h.Store, core.TopicGetRequest{TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)}, Key: key, KeySupplied: true}, core.WithTopicDeployment(e.d))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestTopicsOps_MergeResultsKeysAndOrder(t *testing.T) {
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e := newAddEnvTO(t)
			owner := testkit.TopicUsageBotOne.Owner
			into, from, want := testkit.TopicMergeCollapseSet(2, 2)
			mergeSeedTO(t, e, owner, into, from)
			before := e.usageTO(t, owner)
			req := testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara)
			r, err := mergeCallTO(t, e, form, req)
			if err != nil || r != (core.TopicMergeResult{Outcome: core.TopicOutcomeMerged}) {
				t.Fatalf("merge %+v %v", r, err)
			}
			for _, key := range []string{testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written, strings.ToUpper(testkit.TopicAliasCapybara), testkit.TopicAliasPlatypus} {
				g := mergeGetTO(t, e, owner, key)
				var values []string
				for _, v := range g.Results {
					values = append(values, v.Value)
				}
				var expected []string
				for _, v := range want {
					expected = append(expected, string(v))
				}
				if !slices.Equal(values, expected) || g.DisplayKey != testkit.TopicStoreKeys[0].Written || !slices.Equal(g.Aliases, []string{testkit.TopicAliasPlatypus, testkit.TopicStoreKeys[1].Written, testkit.TopicAliasCapybara}) {
					t.Fatalf("get through merged key %+v", g)
				}
			}
			after := e.usageTO(t, owner)
			if after.TopicsUsed != before.TopicsUsed-1 || after.ValuesUsed != before.ValuesUsed-2 || after.BytesUsed != before.BytesUsed-int64(2*testkit.TopicStoreBulkValueSize) {
				t.Fatalf("usage %+v -> %+v", before, after)
			}
			list, err := core.TopicList(context.Background(), e.fx.h.Store, core.TopicListRequest{TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)}}, core.WithTopicDeployment(e.d))
			if err != nil || len(list.Results) != 1 || list.Results[0].DisplayKey != testkit.TopicStoreKeys[0].Written {
				t.Fatalf("list %+v %v", list, err)
			}
			if _, err = e.addCallTO(addFormsTO[form], owner, testkit.TopicStoreKeys[0].Written, [][]byte{[]byte(testkit.TopicAddValueThird)}); err != nil {
				t.Fatal(err)
			}
			g := mergeGetTO(t, e, owner, testkit.TopicAliasCapybara)
			if g.Results[len(g.Results)-1].Value != testkit.TopicAddValueThird {
				t.Fatal("new add did not follow merged values")
			}
			b, err := core.EncodeTopicResult(r)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err = json.Unmarshal(b, &fields); err != nil {
				t.Fatal(err)
			}
			if len(fields) != 1 || fields["missing"] != nil {
				t.Fatalf("result shape %s", b)
			}
		})
	}
}

func TestTopicsOps_MergeNoOpNeverCompletesOutstandingWork(t *testing.T) {
	for form, f := range addFormsTO {
		for _, tc := range []struct{ name, into, from, outcome, missing string }{
			{"same former source key", testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written, core.TopicOutcomeMerged, ""},
			{"same casing", testkit.TopicKeyPlaceholder, testkit.TopicKeyPlaceholderUpper, core.TopicOutcomeMerged, ""},
			{"missing from", testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[2].Written, core.TopicOutcomeNotFound, core.TopicMissingFromKey},
			{"missing into", testkit.TopicStoreKeys[2].Written, testkit.TopicStoreKeys[0].Written, core.TopicOutcomeNotFound, core.TopicMissingIntoKey},
			{"both missing", testkit.TopicStoreKeys[2].Written, testkit.TopicAliasPlatypus, core.TopicOutcomeNotFound, core.TopicMissingBoth},
		} {
			t.Run(f.name+"/"+tc.name, func(t *testing.T) {
				e := newAddEnvTO(t)
				owner := testkit.TopicUsageBotOne.Owner
				into, from, _ := testkit.TopicMergeCollapseSet(2, 0)
				_, source := testkit.SeedTopicOutstandingMerge(t, e.fx.h.Store, owner, into, from)
				before := e.usageTO(t, owner)
				rows := testkit.TopicValueRowsOf(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0].Written)
				base := len(e.rec.Records())
				r, err := mergeCallTO(t, e, form, testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), tc.into, tc.from))
				if err != nil || r != (core.TopicMergeResult{Outcome: tc.outcome, Missing: tc.missing}) {
					t.Fatalf("no-op %+v %v", r, err)
				}
				if e.usageTO(t, owner) != before || !slices.Equal(rows, testkit.TopicValueRowsOf(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0].Written)) {
					t.Fatal("no-op performed physical work")
				}
				for _, rec := range e.rec.Records()[base:] {
					if len(rec.Statements) != 0 || rec.MergeWork || rec.Batch || rec.VectorsRemoved != 0 {
						t.Fatal("state confirmation changed storage")
					}
				}
				if form == 1 {
					logged, logErr := testkit.ReadTopicTxLog(e.txLog)
					if logErr != nil && !errors.Is(logErr, os.ErrNotExist) {
						t.Fatal(logErr)
					}
					for _, rec := range logged {
						if len(rec.Statements) != 0 || rec.MergeWork || rec.Batch || rec.VectorsRemoved != 0 {
							t.Fatal("state confirmation changed storage")
						}
					}
				}
				var n int
				if err = e.fx.h.Store.DB().QueryRow(`SELECT count(*) FROM topics WHERE topic_id = ? AND state = 'merged'`, source).Scan(&n); err != nil || n != 1 {
					t.Fatal("outstanding source completed")
				}
				b, _ := core.EncodeTopicResult(r)
				var fields map[string]json.RawMessage
				json.Unmarshal(b, &fields)
				if (fields["missing"] != nil) != (tc.missing != "") {
					t.Fatalf("missing JSON field %s", b)
				}
				wantFields := 1
				if tc.missing != "" {
					wantFields++
				}
				if len(fields) != wantFields {
					t.Fatalf("unexpected result fields %s", b)
				}
			})
		}
	}
}

func TestTopicsOps_MergeCompletesMovesBeforeBoundRefusal(t *testing.T) {
	e := newAddEnvTO(t)
	owner := testkit.TopicUsageBotOne.Owner
	into, from, _ := testkit.TopicMergeCollapseSet(2, 0)
	_, source := testkit.SeedTopicOutstandingMerge(t, e.fx.h.Store, owner, into, from)
	// Seed a valid third Topic whose value only exceeds the combined-key bound.
	key := testkit.TopicStoreKeys[2]
	size := core.TopicEmbeddingBound - core.TopicEmbeddingOverhead - int64(len(testkit.TopicStoreKeys[0].Written)+len(testkit.TopicStoreKeys[1].Written)+len(key.Written)+2) + 1
	if _, err := e.fx.h.Store.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{key}, Values: []store.TopicSeedValue{{Bytes: testkit.TopicAddValueOfSize(0, int(size))}}}); err != nil {
		t.Fatal(err)
	}
	before := e.usageTO(t, owner)
	r, err := mergeCallTO(t, e, 0, testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), key.Written, testkit.TopicStoreKeys[0].Written))
	if !reflect.DeepEqual(r, core.TopicMergeResult{}) || err == nil || err.Error() != core.TopicMergeBoundError(core.TopicEmbeddingBound+1).Error() {
		t.Fatalf("refusal %+v %v", r, err)
	}
	var n int
	if err = e.fx.h.Store.DB().QueryRow(`SELECT count(*) FROM topics WHERE topic_id = ?`, source).Scan(&n); err != nil || n != 0 {
		t.Fatal("earlier move not completed")
	}
	if e.usageTO(t, owner) != before {
		t.Fatal("bound refusal changed visible usage")
	}
}

// All supplied entries count, even duplicates, existing values, and requests
// addressing a missing Topic. Refusals leave the whole visible snapshot intact.
func TestTopicsOps_SuppliedItemLimit(t *testing.T) {
	e := newAddEnvTO(t)
	c := testkit.TopicAddCallLimitCases()
	key := testkit.TopicKeyPlaceholder
	for form, f := range addFormsTO {
		for _, items := range [][][]byte{c.ItemOver, c.ItemRepeatedOver} {
			owner := distinctPosterTE(t)
			e.refuseTO(t, "new Topic over count", f, owner, key, items, core.TopicValuesOverItemLimitError(int64(len(items))))
			e.okTO(t, "count boundary", f, owner, key, c.KiBAt)
			e.okTO(t, "existing repeated item", f, owner, key, items[:1])
			before := e.viewTS(t, owner, key)
			e.refuseTO(t, "existing Topic over count", f, owner, key, items, core.TopicValuesOverItemLimitError(int64(len(items))))
			after := e.viewTS(t, owner, key)
			if !reflect.DeepEqual(after, before) {
				t.Fatal("count refusal changed visible state")
			}
			for _, target := range []string{key, testkit.TopicStoreKeys[1].Written} {
				res, err := rmFormsTO[form].remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, target, items...))
				assertRmErrorTS(t, "remove over count", res, err, core.TopicValuesOverItemLimitError(int64(len(items))))
				if !reflect.DeepEqual(e.viewTS(t, owner, key), before) {
					t.Fatal("remove count refusal changed visible state")
				}
			}
			// Invalid input wins even past the count bound; bytes win over count.
			invalid := append(slices.Clone(items), []byte{})
			e.refuseTO(t, "invalid after count", f, owner, key, invalid, core.TopicValueError(int64(len(items)), core.TopicValueEmpty))
			e.refuseTO(t, "bytes before count", f, owner, key, c.FarOver, core.TopicValuesOverCallLimitError(c.FarOverTotal))
			caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValueBytes, 1).With(testkit.TopicsConfigKeyMaxValues, 1)
			e.refuseTO(t, "count before item and owner caps", f, owner, key, items, core.TopicValuesOverItemLimitError(int64(len(items))), capOptTO(caps))
		}
	}
}

// Repeats resolve the currently assigned keys through both core forms. A
// retired merge record never substitutes for a missing or reassigned key.
func TestTopicsOps_MergeRepeatsAcrossRetirementAndReassignment(t *testing.T) {
	for form, f := range addFormsTO {
		for _, mode := range []string{"inline", "retained", "cleaned"} {
			t.Run(f.name+"/"+mode, func(t *testing.T) {
				e := newAddEnvTO(t)
				owner := testkit.TopicUsageBotOne.Owner
				into, from, want := testkit.TopicMergeCollapseSet(2, 1)
				keys := testkit.TopicStoreKeys
				if mode == "inline" {
					mergeSeedTO(t, e, owner, into, from)
				} else {
					testkit.SeedTopicOutstandingMerge(t, e.fx.h.Store, owner, into, from)
				}
				req := testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), keys[0].Written, keys[1].Written)
				merged := func() {
					t.Helper()
					r, err := mergeCallTO(t, e, form, req)
					if err != nil || r != (core.TopicMergeResult{Outcome: core.TopicOutcomeMerged}) {
						t.Fatalf("merge %+v %v", r, err)
					}
				}
				merged()
				if mode == "cleaned" {
					testkit.WaitTopicCondition(t, "deferred merge source retired", func() (bool, string) {
						work, found, err := e.fx.h.Store.FindTopicCleanup(context.Background())
						if err != nil {
							t.Fatal(err)
						}
						if !found {
							return true, ""
						}
						if _, err = e.fx.h.Store.RunTopicCleanupBatch(context.Background(), work); err != nil {
							t.Fatal(err)
						}
						return false, string(work.Kind)
					})
				}
				before := e.talSnap(t, owner, keys[0].Written)
				merged()
				e.talWantUnchanged(t, "unchanged repeated merge", before, owner, keys[0].Written)
				page := mergeGetTO(t, e, owner, keys[1].Written)
				var values []string
				for _, v := range page.Results {
					values = append(values, v.Value)
				}
				if !slices.Equal(values, testkit.TopicItemStrings(want)) {
					t.Fatalf("merged values %q", values)
				}
				// Remove the former source key from the survivor. The old merge is now
				// missing, even while its deferred source record remains.
				rm, err := e.talRemoveCall(talFormsTO[form], owner, keys[0].Written, []string{keys[1].Written})
				if err != nil || !slices.Equal(rm.Outcomes, testkit.TopicNotSetOutcomes(1)) {
					t.Fatalf("remove former key %+v %v", rm, err)
				}
				r, err := mergeCallTO(t, e, form, req)
				if err != nil || r != (core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingFromKey}) {
					t.Fatalf("missing current source %+v %v", r, err)
				}
				// Reuse the same source spelling for a new Topic; the repeated request
				// performs an ordinary merge of the newly addressed value.
				e.okTO(t, "recreate source", f, owner, keys[1].Written, [][]byte{[]byte(testkit.TopicAddValueThird)})
				merged()
				page = mergeGetTO(t, e, owner, keys[1].Written)
				values = nil
				for _, v := range page.Results {
					values = append(values, v.Value)
				}
				expected := append(testkit.TopicItemStrings(want), testkit.TopicAddValueThird)
				if page.DisplayKey != keys[0].Written || !slices.Equal(values, expected) {
					t.Fatalf("reassigned merge page %+v", page)
				}
			})
		}
	}
}

func TestTopicsOps_RepeatsDoNotFollowRemovedAddressingAliases(t *testing.T) {
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e := newAddEnvTO(t)
			owner := testkit.TopicUsageBotOne.Owner
			key, other, alias := testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written, testkit.TopicAliasWombat
			e.rmSeedTO(t, owner, key, []byte(testkit.TopicAddValueFirst))
			e.rmSeedTO(t, owner, other, []byte(testkit.TopicAddValueSecond))
			e.talAdded(t, talFormsTO[form], owner, key, alias)
			rm, err := e.talRemoveCall(talFormsTO[form], owner, alias, []string{alias, alias})
			if err != nil || !slices.Equal(rm.Outcomes, testkit.TopicNotSetOutcomes(2)) {
				t.Fatalf("remove addressing alias %+v %v", rm, err)
			}
			original := e.talSnap(t, owner, key)
			rm, err = e.talRemoveCall(talFormsTO[form], owner, alias, []string{alias, alias})
			if err != nil || !slices.Equal(rm.Outcomes, testkit.TopicNotSetOutcomes(2)) {
				t.Fatalf("repeat absent alias %+v %v", rm, err)
			}
			ad, err := e.talAddCall(talFormsTO[form], owner, alias, []string{key})
			if err != nil || !slices.Equal(ad.Outcomes, testkit.TopicNotSetOutcomes(1)) {
				t.Fatalf("missing addressing key %+v %v", ad, err)
			}
			removed, err := rmFormsTO[form].remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, alias, []byte(testkit.TopicAddValueFirst)))
			rmWantRemoveTO(t, "remove missing alias", removed, err, core.TopicOutcomeNotStored)
			if mergeGetTO(t, e, owner, alias).Found {
				t.Fatal("non-add recreated missing key")
			}
			e.talWantUnchanged(t, "missing alias repeats", original, owner, key)
			e.talAdded(t, talFormsTO[form], owner, other, alias)
			// The repeated remove now names the other Topic and deletes its last
			// value; it must leave the former target intact.
			removed, err = rmFormsTO[form].remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, alias, []byte(testkit.TopicAddValueSecond)))
			rmWantRemoveTO(t, "remove current alias", removed, err, core.TopicOutcomeNotStored)
			if mergeGetTO(t, e, owner, other).Found || mergeGetTO(t, e, owner, alias).Found {
				t.Fatal("current alias target survived last-value removal")
			}
			if after := e.talSnap(t, owner, key); !reflect.DeepEqual(after.state, original.state) || !slices.Equal(after.values, original.values) {
				t.Fatal("current-key remove changed former target")
			}
			if got, want := e.usageTO(t, owner), rmUsageWantTO(key, []byte(testkit.TopicAddValueFirst)); got != want {
				t.Fatalf("current target usage %+v; want %+v", got, want)
			}
			e.okTO(t, "add recreates missing alias", f, owner, alias, [][]byte{[]byte(testkit.TopicAddValueThird)})
			if page := mergeGetTO(t, e, owner, alias); page.DisplayKey != alias || len(page.Results) != 1 || page.Results[0].Value != testkit.TopicAddValueThird {
				t.Fatalf("recreated Topic %+v", page)
			}
			for range 2 {
				del, err := rmFormsTO[form].del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, alias))
				if err != nil || del.State != core.TopicStateAbsent {
					t.Fatalf("delete current key %+v %v", del, err)
				}
			}
			if after := e.talSnap(t, owner, key); !reflect.DeepEqual(after.state, original.state) || !slices.Equal(after.values, original.values) {
				t.Fatal("recreated key delete changed former target")
			}
			if got, want := e.usageTO(t, owner), rmUsageWantTO(key, []byte(testkit.TopicAddValueFirst)); got != want {
				t.Fatalf("recreated key delete usage %+v; want %+v", got, want)
			}
		})
	}
}

func TestTopicsOps_StateOnlyRepeatsPreserveCompleteData(t *testing.T) {
	for form, f := range addFormsTO {
		for _, tc := range testkit.TopicRetryCases() {
			t.Run(f.name+"/"+string(tc.Op), func(t *testing.T) {
				e := newAddEnvTO(t)
				owner := testkit.TopicUsageBotOne.Owner
				run := func(req testkit.TopicRequest) core.TopicResult {
					t.Helper()
					var res core.TopicResult
					var err error
					switch req.Op {
					case testkit.TopicOpAdd:
						res, err = e.addCallTO(f, owner, *req.Key, testkit.TopicAddBytes(req.Values...))
					case testkit.TopicOpRemove:
						res, err = rmFormsTO[form].remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, *req.Key, testkit.TopicAddBytes(req.Values...)...))
					case testkit.TopicOpDelete:
						res, err = rmFormsTO[form].del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, *req.Key))
					case testkit.TopicOpAliasAdd:
						res, err = e.talAddCall(talFormsTO[form], owner, *req.Key, req.Aliases)
					case testkit.TopicOpAliasRemove:
						res, err = e.talRemoveCall(talFormsTO[form], owner, *req.Key, req.Aliases)
					case testkit.TopicOpMerge:
						res, err = mergeCallTO(t, e, form, testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), *req.IntoKey, *req.FromKey))
					default:
						t.Fatal("unexpected write operation")
					}
					if err != nil {
						t.Fatal(err)
					}
					return res
				}
				for _, req := range tc.Setup {
					run(req)
				}
				first, err := core.EncodeTopicResult(run(tc.Request))
				if err != nil {
					t.Fatal(err)
				}
				want, err := core.EncodeTopicResult(tc.Want)
				if err != nil || !bytes.Equal(first, want) {
					t.Fatalf("result %s; want %s: %v", first, want, err)
				}
				tc.CheckFinal(t, testkit.ReadTopicRetrySnapshot(t, e.fx.h.StateDir, owner))
				before := testkit.ReadTopicDataSnapshot(t, e.fx.h.Store)
				for range 2 {
					again, err := core.EncodeTopicResult(run(tc.Request))
					if err != nil || !bytes.Equal(again, first) {
						t.Fatalf("repeat %s; want %s: %v", again, first, err)
					}
				}
				after := testkit.ReadTopicDataSnapshot(t, e.fx.h.Store)
				if !reflect.DeepEqual(before, after) {
					t.Fatal("unchanged repeats changed values, keys, usage, embedding metadata or vectors")
				}
			})
		}
	}
}

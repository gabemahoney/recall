package core_test

// Scope: Topic operation semantics and results (Topics SRD SR-17.5).
// This Epic starts the file with usage; Epic 6b adds add.
//
// Covers SR-5.9 (the usage shape), SR-5.1 (`intent`), SR-4.2 (limits
// come from the topics.yaml passed in), SR-1.4 (a well-formed unknown
// target reads as an owner with no Topics) and Resolutions 12 and 35;
// PRD CE-26 (usage) and RS-9 at unit level. Every row runs on both core
// forms (topicFormsTI) of an enforced connector deployment over the
// JSONL main fixture.
//
//   - TestTopicsOps_UsageOwnerWithNoRecord: zeros and the default limits.
//   - TestTopicsOps_UsageSeededOwnerReadsOnlyItsOwn: exactly its own
//     seeded figures, never another owner's.
//   - TestTopicsOps_UsageLimitsFromTopicsConfig: each limit from the
//     caps spec passed in, unset keys at their defaults, and nothing read
//     from the state directory's topics.yaml by core.
//   - TestTopicsOps_UsageResultShape: exactly SR-5.9's six keys, in
//     order.
//   - TestTopicsOps_UsageIntentHasNoEffect: `intent` supplied, empty or
//     absent gives byte-identical results.
//   - TestTopicsOps_UsageIgnoresMessageAvailability: an upgrade in
//     progress and a failing connector refuse no usage call (SR-7.5).
//   - TestTopicsOps_StateDirFormReadsOnly: the CLI form over a missing
//     database reads it as empty and creates nothing; over an existing
//     one with the latch unset, admin, owner and refused calls leave its
//     bytes, user_version and latch unchanged.
//   - TestTopicsOps_AdminUnknownOwnerReadsAsOwnerWithNoTopics.
//
// Every figure is compared with a testkit or config constant: the named
// figure sets (testkit.TopicUsageSeeds) and the documented caps
// (testkit.TopicsConfigDefaults, the topics.yaml fixtures' Want).
//
// Not here: who may read whose usage (topics_identity_test.go); the
// errors (topics_errors_test.go); the store read and its snapshot
// (internal/store/topic_read_test.go); both surfaces end to end (the
// acceptance tests).
//
// Helpers use the TO suffix; the fixture, forms and assertions are
// topics_identity_test.go's, and cliUsageTE topics_errors_test.go's.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"slices"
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
// over a connector deployment never writes (Resolution 6):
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

		res, err := cliUsageTE(ctx, dir, asAdmin)
		if want := usageWantTI(store.TopicUsage{}, testkit.TopicsConfigDefaults()); err != nil || res != want {
			t.Errorf("admin usage = (%+v, %v), want (%+v, nil)", res, err, want)
		}
		res, err = cliUsageTE(ctx, dir, asBot)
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
				res, err := cliUsageTE(ctx, dir, c.req)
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

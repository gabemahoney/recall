package main

// The order of a one-shot Topic call's reads and its effects on the state
// directory (SR-4.2 part, SR-7.1 on the CLI, SR-7.2 CLI tier 2, SR-1.1 and
// SR-1.2 read-only resolution; PRD CE-15 and CE-22), driven in-process
// through Execute under isolate(). A separate file from topic_test.go: its
// subject is cross-input ordering and the state directory, not rendering.
//
// Order. Each row of TestTopicOrder_FirstErrorWins combines several faults
// on one enforced connector deployment and expects exactly the earliest
// one's text: tier 1 (a flag with no value), an invalid topics.yaml (an
// unreadable one and a content-invalid one), an invalid RECALL_QUERY_LOG,
// an unreadable database (its path is a directory) and an undeclared
// caller (tier 3). The expected texts come from the loader
// (config.ReadTopicsConfig on the same directory), config.ResolveQueryLogging
// and core's catalogue, never retyped. A row whose error is not tier 1
// leaves the state directory byte-identical (testkit.SnapshotDir, less the
// empty -shm and -wal files a reader of a WAL database creates): nothing
// was opened for writing, and no rejection row was recorded.
//
// Add's input. TestTopicOrder_AddValuesFile places the --values-file read
// after topics.yaml and RECALL_QUERY_LOG and before tier 2, and checks that
// an invalid topics.yaml is reported ahead of `database unavailable` on add
// (CE-23).
//
// Next call. An edit of topics.yaml between two calls changes the limits
// the second call reports (CE-22); caps are read on every call.
//
// Read-only effects. Over an existing database, and over a state directory
// with no database at all, a tier-3 refusal, a tier-4 refusal and a
// successful call, with query logging off, each leave the directory byte-identical, the enforcement
// latch unset and no database created.
//
// Not here: the loader's rules (internal/config), that no other command
// reads topics.yaml (topicsconfig_other_commands_test.go), the rendering
// and per-tier texts (topic_test.go) and rejection rows
// (rejection_topic_test.go).

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// copyStateTT replaces a fresh directory with a copy of tpl and returns it.
func copyStateTT(t *testing.T, tpl string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "state")
	copyTreeOC(t, tpl, dir)
	return dir
}

// snapTT is testkit.SnapshotDir of dir without the SQLite -shm and -wal
// files, which a reader of a WAL database creates empty when it opens it.
// The -wal file must hold nothing: a write would leave frames in it.
func snapTT(t *testing.T, dir string) testkit.DirSnapshot {
	t.Helper()
	db := filepath.Base(config.DBPath(dir))
	if info, err := os.Stat(config.DBPath(dir) + "-wal"); err == nil && info.Size() != 0 {
		t.Errorf("the write-ahead log holds %d bytes: something wrote to the database", info.Size())
	}
	return testkit.SnapshotDir(t, dir, db+"-shm", db+"-wal")
}

// dbDownTT makes dir's database unreadable: its path becomes a directory.
func dbDownTT(t *testing.T, dir string) {
	t.Helper()
	removeDBTT(t, dir)
	if err := os.Mkdir(config.DBPath(dir), 0o700); err != nil {
		t.Fatalf("test-setup: make the database path a directory: %v", err)
	}
}

// removeDBTT removes dir's database and its sidecar files.
func removeDBTT(t *testing.T, dir string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if err := os.RemoveAll(config.DBPath(dir) + suffix); err != nil {
			t.Fatalf("test-setup: remove the database: %v", err)
		}
	}
}

// TestTopicOrder_FirstErrorWins: every row combines faults and prints only
// the earliest one's error (SR-7.1).
func TestTopicOrder_FirstErrorWins(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateTT(t, deployEnforcedTT)
	usage := strings.Join(testkit.TopicCommand(testkit.TopicOpUsage), " ")
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	unreadable, invalid := testkit.TopicsConfigInvalidUnreadable(), testkit.TopicsConfigInvalidNotPositive()
	tier1 := usage + ": flag " + owner + " needs a value"

	rows := []struct {
		name   string
		topics *testkit.TopicsConfigFixture
		qlog   bool // an invalid RECALL_QUERY_LOG
		dbDown bool
		decl   []string
		extra  []string
		// want returns the expected text; dir is the row's state directory.
		want func(t *testing.T, dir string) string
		// writes: the row records a rejection, so the directory changes.
		writes bool
	}{
		{name: "tier 1 over every later fault", topics: &unreadable, qlog: true, extra: []string{owner},
			want:   func(*testing.T, string) string { return tier1 },
			writes: true},
		{name: "an unreadable topics.yaml over the rest", topics: &unreadable, qlog: true, dbDown: true, want: loaderLineTT},
		{name: "an invalid topics.yaml over the rest", topics: &invalid, qlog: true, dbDown: true, want: loaderLineTT},
		{name: "an invalid RECALL_QUERY_LOG over a database that is down", qlog: true, dbDown: true, want: queryLogLineTT},
		{name: "a database that is down over tier 3", dbDown: true,
			want: func(*testing.T, string) string { return core.ErrTopicDatabaseUnavailable.Error() }},
		{name: "a database that is down over tier 4", dbDown: true, decl: declBotTT, extra: []string{owner, runToken(t)},
			want: func(*testing.T, string) string { return core.ErrTopicDatabaseUnavailable.Error() }},
		{name: "control: tier 3 alone",
			want: func(*testing.T, string) string { return core.ErrTopicCallerIdentityRequired.Error() }},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if r.topics != nil {
				r.topics.Write(t, dir)
			}
			if r.dbDown {
				dbDownTT(t, dir)
			}
			if r.qlog {
				t.Setenv(config.QueryLogEnvVar, runToken(t))
			}
			want := r.want(t, dir)
			before := snapTT(t, dir)
			code, stdout, stderr := runBounded(t, topicArgvTT(dir, r.decl, r.extra...)...)
			if code != 1 || stdout != "" || stderr != "recall: "+want+"\n" {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 1, empty stdout and stderr %q", code, stdout, stderr, "recall: "+want+"\n")
			}
			if diff := before.Diff(snapTT(t, dir)); !r.writes && len(diff) != 0 {
				t.Errorf("the state directory changed: %v", diff)
			}
		})
	}
}

// loaderLineTT is the line the loader reports for dir's topics.yaml.
func loaderLineTT(t *testing.T, dir string) string {
	t.Helper()
	_, err := config.ReadTopicsConfig(dir)
	if err == nil {
		t.Fatalf("test-setup: topics.yaml in %s loads", dir)
	}
	return err.Error()
}

// queryLogLineTT is the message of the invalid RECALL_QUERY_LOG in force.
func queryLogLineTT(t *testing.T, _ string) string {
	t.Helper()
	// The caller sets the variable before asking, so ask after it.
	_, err := config.ResolveQueryLogging()
	if err == nil {
		t.Fatalf("test-setup: RECALL_QUERY_LOG is valid")
	}
	return err.Error()
}

// TestTopicOrder_EditBetweenCallsChangesLimits: the caps are read on every
// call, so an edit of topics.yaml shows in the next call's limits.
func TestTopicOrder_EditBetweenCallsChangesLimits(t *testing.T) {
	topicSecretsTT(t)
	dir := prepareTopicStateTT(t, deployEnforcedTT)
	seed := testkit.TopicUsageBotOne

	read := func(caps testkit.TopicsCaps, when string) {
		t.Helper()
		code, stdout, stderr := runBounded(t, topicArgvTT(dir, declBotTT, testkit.TopicJSONFlag)...)
		if want := wantJSONTT(t, topicWantTT(seed, caps)); code != 0 || stderr != "" || stdout != want {
			t.Fatalf("%s: exit %d, stdout %q, stderr %q; want exit 0, stdout %q", when, code, stdout, stderr, want)
		}
	}
	read(testkit.TopicsConfigDefaults(), "no topics.yaml")
	edited := testkit.TopicsConfigAllPlanted()
	if edited.Want == testkit.TopicsConfigDefaults() {
		t.Fatalf("test-setup: the planted caps equal the defaults")
	}
	edited.Write(t, dir)
	read(edited.Want, "after the edit")
	testkit.TopicsConfigAbsent().Write(t, dir)
	read(testkit.TopicsConfigDefaults(), "after removing the file")
}

// TestTopicOrder_ReadOnlyEffects: a tier-3 refusal, a tier-4 refusal and a
// successful call leave the state directory byte-identical, the
// enforcement latch unset and no database created, over an existing
// database and over none.
func TestTopicOrder_ReadOnlyEffects(t *testing.T) {
	// Isolate the operation and deployment resolution from optional log writes.
	topicSecretsTT(t)
	t.Setenv(config.QueryLogEnvVar, "off")
	tpl := prepareTopicStateTT(t, deployEnforcedTT)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	other := testkit.TopicUsageBotTwo.Owner

	states := []struct {
		name string
		prep func(t *testing.T, dir string)
		// ok is the successful call's argv, for a state where it can name
		// an owner.
		okDecl  []string
		okExtra []string
	}{
		{"existing database", func(*testing.T, string) {}, declBotTT, nil},
		{"no database", removeDBTT, declAdminTT, []string{owner, other}},
	}
	calls := []struct {
		name  string
		decl  []string
		extra []string
		code  int
	}{
		{"tier 3", nil, nil, 1},
		{"tier 4", declAdminTT, nil, 1},
	}
	for _, s := range states {
		t.Run(s.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			s.prep(t, dir)
			ctx := context.Background()
			if latch, err := core.EnforcementLatchStateDir(ctx, dir); err != nil || latch.Set {
				t.Fatalf("test-setup: latch %+v (err %v), want unset", latch, err)
			}
			_, dbErr := os.Lstat(config.DBPath(dir))
			dbExisted := dbErr == nil
			all := append(calls, struct {
				name  string
				decl  []string
				extra []string
				code  int
			}{"success", s.okDecl, s.okExtra, 0})
			for _, c := range all {
				before := snapTT(t, dir)
				code, stdout, stderr := runBounded(t, topicArgvTT(dir, c.decl, c.extra...)...)
				if code != c.code || (c.code == 0) != (stdout != "") {
					t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit %d", c.name, code, stdout, stderr, c.code)
				}
				if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
					t.Errorf("%s changed the state directory: %v", c.name, diff)
				}
				if latch, err := core.EnforcementLatchStateDir(ctx, dir); err != nil || latch.Set {
					t.Errorf("%s: latch %+v (err %v), want unset", c.name, latch, err)
				}
				if _, err := os.Lstat(config.DBPath(dir)); (err == nil) != dbExisted {
					t.Errorf("%s: database exists %v, want %v", c.name, err == nil, dbExisted)
				}
			}
		})
	}
}

// TestTopicOrder_AddValuesFile: add reads --values-file after topics.yaml
// and RECALL_QUERY_LOG and before tier 2 (SR-7.1, SR-7.2): an unreadable
// file is reported over a database that is down, an undeclared caller and
// an invalid key, and after an invalid topics.yaml and an invalid
// RECALL_QUERY_LOG. The rows with a readable input check CE-23: an invalid
// topics.yaml is reported ahead of `database unavailable` on add. A row
// whose error is not tier 1 leaves the state directory byte-identical.
func TestTopicOrder_AddValuesFile(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	add := strings.Join(testkit.TopicCommand(testkit.TopicOpAdd), " ")
	unreadable, invalid := testkit.TopicsConfigInvalidUnreadable(), testkit.TopicsConfigInvalidNotPositive()
	key, value := testkit.TopicAddKeys(1)[0], testkit.TopicAddValueFirst
	fixed := func(*testing.T, string) string { return add + ": " + valuesFlag + ": cannot read the input" }
	missing := filepath.Join(t.TempDir(), "no-such-input")
	readable := valuesFileTT(t, []byte(value))

	rows := []struct {
		name   string
		topics *testkit.TopicsConfigFixture
		qlog   bool
		dbDown bool
		decl   []string
		args   []string
		want   func(t *testing.T, dir string) string
		writes bool
	}{
		{name: "tier 1 over an unreadable file", args: []string{key, valuesFlag, missing, owner},
			want: func(*testing.T, string) string { return add + ": flag " + owner + " needs a value" }, writes: true},
		{name: "an invalid topics.yaml over an unreadable file", topics: &invalid, args: []string{key, valuesFlag, missing}, want: loaderLineTT},
		{name: "an unreadable topics.yaml over an unreadable file", topics: &unreadable, args: []string{key, valuesFlag, missing}, want: loaderLineTT},
		{name: "an invalid RECALL_QUERY_LOG over an unreadable file", qlog: true, args: []string{key, valuesFlag, missing}, want: queryLogLineTT},
		{name: "an unreadable file over a database that is down", dbDown: true, decl: declBotTT, args: []string{key, valuesFlag, missing}, want: fixed},
		{name: "an unreadable file over tier 3", args: []string{key, valuesFlag, missing}, want: fixed},
		{name: "an unreadable file over an invalid key", decl: declBotTT, args: []string{"a\xffb", valuesFlag, missing}, want: fixed},
		{name: "an unreadable file over no key", decl: declBotTT, args: []string{valuesFlag, missing}, want: fixed},
		{name: "CE-23: an invalid topics.yaml over a database that is down", topics: &invalid, dbDown: true, decl: declBotTT,
			args: []string{key, valuesFlag, readable}, want: loaderLineTT},
		{name: "an invalid RECALL_QUERY_LOG over a database that is down", qlog: true, dbDown: true, decl: declBotTT,
			args: []string{key, value}, want: queryLogLineTT},
		{name: "a database that is down over tier 3", dbDown: true, args: []string{key, valuesFlag, readable},
			want: func(*testing.T, string) string { return core.ErrTopicDatabaseUnavailable.Error() }},
		{name: "control: tier 3 alone", args: []string{key, valuesFlag, readable},
			want: func(*testing.T, string) string { return core.ErrTopicCallerIdentityRequired.Error() }},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if r.topics != nil {
				r.topics.Write(t, dir)
			}
			if r.dbDown {
				dbDownTT(t, dir)
			}
			if r.qlog {
				t.Setenv(config.QueryLogEnvVar, runToken(t))
			}
			want := r.want(t, dir)
			before := snapTT(t, dir)
			code, stdout, stderr := runBounded(t, addArgvTT(dir, r.decl, r.args...)...)
			if code != 1 || stdout != "" || stderr != "recall: "+want+"\n" {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 1, empty stdout and stderr %q", code, stdout, stderr, "recall: "+want+"\n")
			}
			if strings.Contains(stderr, missing) {
				t.Errorf("stderr names the file path: %q", stderr)
			}
			if diff := before.Diff(snapTT(t, dir)); !r.writes && len(diff) != 0 {
				t.Errorf("the state directory changed: %v", diff)
			}
		})
	}
}

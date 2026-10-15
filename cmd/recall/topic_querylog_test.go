package main

// One-shot Topic logging uses an existing database, honors the switch on each
// invocation and preserves early refusal and read-only deployment behavior.

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func logRowsTQ(t *testing.T, dir string) []testkit.QueryLogEntry {
	t.Helper()
	rows, err := testkit.ReadQueryLogStateDir(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	n, err := testkit.CountTopicQueryLogStateDir(context.Background(), dir)
	if err != nil || n != len(rows) {
		t.Fatalf("companion count %d for %d rows: %v", n, len(rows), err)
	}
	return rows
}

func logArgvTQ(t *testing.T, dir string, r testkit.TopicRequest, admin bool) []string {
	t.Helper()
	args, err := testkit.TopicCLIArgs(dir, r, true)
	if err != nil {
		t.Fatal(err)
	}
	decl := declBotTT
	if admin {
		decl = declAdminTT
	}
	return append(append([]string{}, decl...), args...)
}

func TestTopicQueryLog_CLIExistingDatabaseAndSwitch(t *testing.T) {
	topicSecretsTT(t)
	dir := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	r := testkit.TopicRequest{Op: testkit.TopicOpUsage, Owner: testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)}
	code, out, errout := runBounded(t, logArgvTQ(t, dir, r, false)...)
	if code != 1 || out != "" || errout != "recall: "+core.ErrTopicAdminCallerRequired.Error()+"\n" {
		t.Fatal("tier4 response changed")
	}
	rows := logRowsTQ(t, dir)
	if len(rows) != 1 || !rows[0].Refused || rows[0].RefusalReason.String != core.ErrTopicAdminCallerRequired.Error() {
		t.Fatal("tier4 did not log exactly once")
	}
	r.Owner = nil
	for _, setting := range []string{"off", "on", "off", ""} {
		t.Setenv(config.QueryLogEnvVar, setting)
		before := len(logRowsTQ(t, dir))
		code, _, _ = runBounded(t, logArgvTQ(t, dir, r, false)...)
		if code != 0 {
			t.Fatal("usage refused")
		}
		delta := 1
		if setting == "off" {
			delta = 0
		}
		if got := len(logRowsTQ(t, dir)) - before; got != delta {
			t.Fatalf("switch %q: delta=%d want=%d", setting, got, delta)
		}
	}
	t.Setenv(config.QueryLogEnvVar, runToken(t))
	before := len(logRowsTQ(t, dir))
	code, out, errout = runBounded(t, logArgvTQ(t, dir, r, false)...)
	if code != 1 || out != "" || !strings.Contains(errout, queryLogLineTT(t, dir)) {
		t.Fatal("invalid log switch response changed")
	}
	if len(logRowsTQ(t, dir)) != before {
		t.Fatal("invalid switch wrote a row")
	}
}

func TestTopicQueryLog_CLIMissingDatabaseAndFreshAdd(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	for _, op := range []testkit.TopicOp{testkit.TopicOpUsage, testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch} {
		t.Run(string(op), func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			removeDBTT(t, dir)
			r := testkit.TopicRequest{Op: op, Owner: testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)}
			if op == testkit.TopicOpOwners {
				r.Owner = nil
			}
			if op == testkit.TopicOpGet {
				r.Key = testkit.TopicKeyArg(testkit.TopicKeyPlaceholder)
			}
			if op == testkit.TopicOpSearch {
				r.Text = testkit.TopicTextArg(testkit.TopicSearchWordA)
				r.Mode = testkit.TopicModeArg(core.TopicSearchModeLexical)
			}
			if op == testkit.TopicOpAdd {
				r.Key = testkit.TopicKeyArg("")
				r.Values = []string{testkit.TopicAddValueFirst}
			}
			if op == testkit.TopicOpAliasAdd || op == testkit.TopicOpAliasRemove {
				r.Key = testkit.TopicKeyArg("")
				r.Aliases = []string{testkit.TopicAliasWombat}
			}
			before := snapTT(t, dir)
			// Writes have missing arguments, rejected before they can create a DB.
			code, out, stderr := runBounded(t, logArgvTQ(t, dir, r, true)...)
			if op == testkit.TopicOpAdd || op == testkit.TopicOpAliasAdd || op == testkit.TopicOpAliasRemove {
				if code != 1 || out == "" && stderr == "" {
					t.Fatal("missing arguments not refused")
				}
			} else if code != 0 {
				t.Fatalf("empty read failed: %s", stderr)
			}
			if _, err := os.Stat(config.DBPath(dir)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("call created database; exit=%d stderr=%s", code, stderr)
			}
			if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
				t.Fatalf("early call changed state: %v", diff)
			}
			bad := r
			want := core.ErrTopicOwnerMalformed.Error()
			if op == testkit.TopicOpOwners {
				bad.K = testkit.TopicKArg(0)
				want = core.TopicKTooSmallError(0).Error()
			} else {
				bad.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
			}
			t.Setenv(config.QueryLogEnvVar, "on")
			c1, o1, e1 := runBounded(t, logArgvTQ(t, dir, bad, true)...)
			t.Setenv(config.QueryLogEnvVar, "off")
			c2, o2, e2 := runBounded(t, logArgvTQ(t, dir, bad, true)...)
			if c1 != 1 || o1 != "" || e1 != "recall: "+want+"\n" || c1 != c2 || o1 != o2 || e1 != e2 {
				t.Fatal("tier5 early refusal changed with logging")
			}
			if _, err := os.Stat(config.DBPath(dir)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatal("tier5 read refusal created a database")
			}
			if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
				t.Fatal("tier5 read refusal changed state")
			}
			t.Setenv(config.QueryLogEnvVar, "on")
			// Tier4 is the same with the switch on or off and never creates a DB.
			r.Owner = nil
			if op == testkit.TopicOpOwners {
				r.Owner = testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
			}
			admin := op != testkit.TopicOpOwners
			code, out, stderr = runBounded(t, logArgvTQ(t, dir, r, admin)...)
			t.Setenv(config.QueryLogEnvVar, "off")
			c2, o2, e2 = runBounded(t, logArgvTQ(t, dir, r, admin)...)
			if code != c2 || out != o2 || stderr != e2 {
				t.Fatal("logging changed early refusal")
			}
			if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
				t.Fatal("tier4 changed state")
			}
		})
	}
	dir := copyStateTT(t, tpl)
	removeDBTT(t, dir)
	r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(testkit.TopicKeyPlaceholder), Values: []string{testkit.TopicAddValueFirst}, Owner: testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)}
	code, _, stderr := runBounded(t, logArgvTQ(t, dir, r, true)...)
	if code != 0 {
		t.Fatalf("fresh add: %s", stderr)
	}
	if rows := logRowsTQ(t, dir); len(rows) != 1 || rows[0].Refused {
		t.Fatal("successful fresh add did not log")
	}
	// A refused write may create a migrated database for its own checks, but
	// that same call cannot use the new database as a refusal log destination.
	dir = copyStateTT(t, tpl)
	removeDBTT(t, dir)
	caps := testkit.TopicsConfigWith(testkit.TopicsCapsSpec{MaxValueBytes: testkit.TopicsCap(1)})
	caps.Write(t, dir)
	code, _, _ = runBounded(t, logArgvTQ(t, dir, r, true)...)
	if code != 1 {
		t.Fatal("value cap not refused")
	}
	if _, err := os.Stat(config.DBPath(dir)); err == nil {
		if len(logRowsTQ(t, dir)) != 0 {
			t.Fatal("refusal logged into database created by same call")
		}
	}
}

func TestTopicQueryLog_CLIReadsAndConfigError(t *testing.T) {
	topicSecretsTT(t)
	for _, bad := range []bool{false, true} {
		t.Run(map[bool]string{false: "normal", true: "configError"}[bad], func(t *testing.T) {
			kind := deployEnforcedTT
			if bad {
				kind = deployConfigErrorTT
			}
			dir := prepareTopicStateSeedTT(t, kind, false)
			for _, op := range []testkit.TopicOp{testkit.TopicOpUsage, testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch} {
				r := testkit.TopicRequest{Op: op, Owner: testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)}
				if op == testkit.TopicOpOwners {
					r.Owner = nil
				}
				if op == testkit.TopicOpGet {
					r.Key = testkit.TopicKeyArg(testkit.TopicKeyPlaceholder)
				}
				if op == testkit.TopicOpSearch {
					r.Text = testkit.TopicTextArg(testkit.TopicSearchWordA)
					r.Mode = testkit.TopicModeArg(core.TopicSearchModeLexical)
				}
				before := len(logRowsTQ(t, dir))
				code, _, stderr := runBounded(t, logArgvTQ(t, dir, r, true)...)
				if code != 0 {
					t.Fatalf("%s read: %s", op, stderr)
				}
				want := 1
				if bad {
					want = 0
				}
				if len(logRowsTQ(t, dir))-before != want {
					t.Fatalf("%s wrong logging gate", op)
				}
				r.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
				_, _, _ = runBounded(t, logArgvTQ(t, dir, r, true)...)
				if bad && len(logRowsTQ(t, dir)) != before {
					t.Fatal("admin config-error refusal logged")
				}
			}
			before := len(logRowsTQ(t, dir))
			testkit.TopicsConfigInvalidNotPositive().Write(t, dir)
			code, _, _ := runBounded(t, topicArgvTT(dir, declBotTT)...)
			if code != 1 || len(logRowsTQ(t, dir)) != before {
				t.Fatal("invalid topics config wrote a row")
			}
		})
	}
}

func TestTopicQueryLog_CLISwallowsWritableOpenFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("t3.f43.fz.8s.yk: permission fixture requires a non-root process")
	}
	topicSecretsTT(t)
	dir := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	reader, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := reader.TopicUsage(context.Background(), testkit.RosterBotFresh.Poster); err != nil {
		t.Fatal(err)
	}
	owner := testkit.TopicLogMarker(t)
	r := testkit.TopicRequest{Op: testkit.TopicOpUsage, Owner: testkit.TopicOwnerArg(owner)}
	// Keep the state directory writable for the CLI's startup probe, while
	// the database file itself can be read but cannot be opened for writing.
	if err := os.Chmod(config.DBPath(dir), 0o444); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(config.DBPath(dir), 0o600)
	code, out, stderr := runBounded(t, logArgvTQ(t, dir, r, false)...)
	if err := os.Chmod(config.DBPath(dir), 0o600); err != nil {
		t.Fatal(err)
	}
	if code != 1 || out != "" || !strings.Contains(stderr, "recall: "+core.ErrTopicAdminCallerRequired.Error()+"\n") {
		t.Fatalf("open failure changed tier4 response: exit=%d stderr=%s", code, strings.ReplaceAll(stderr, owner, "[owner]"))
	}
	if strings.Count(stderr, "\n") > 2 {
		t.Error("open failure printed more than one diagnostic")
	}
	if strings.Contains(stderr, owner) || strings.Contains(stderr, testkit.RosterBotFresh.Poster) {
		t.Error("diagnostic leaked input")
	}
	if len(logRowsTQ(t, dir)) != 0 {
		t.Fatal("failed log open inserted a row")
	}
}

func TestTopicQueryLog_CLIAdminConfigErrorLateTiers(t *testing.T) {
	topicSecretsTT(t)
	dir := prepareTopicStateSeedTT(t, deployConfigErrorTT, false)
	keys := testkit.TopicAddCapKeys()
	owner := testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
	for _, key := range keys[:len(keys)-1] {
		r := testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(key), Values: []string{testkit.TopicAddValueFirst}, Owner: owner}
		code, _, _ := runBounded(t, logArgvTQ(t, dir, r, true)...)
		if code != 0 {
			t.Fatal("config-error admin seed refused")
		}
	}
	oversized := testkit.TopicAddOversizeOfDefaults()
	rows := []struct {
		name string
		r    testkit.TopicRequest
		want string
	}{
		{"tier4", testkit.TopicRequest{Op: testkit.TopicOpUsage}, core.ErrTopicOwnerRequired.Error()},
		{"tier5", testkit.TopicRequest{Op: testkit.TopicOpUsage, Owner: testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)}, core.ErrTopicOwnerMalformed.Error()},
		{"tier6", testkit.TopicRequest{Op: testkit.TopicOpSearch, Owner: owner, Text: testkit.TopicTextArg(testkit.TopicSearchWordA), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic)}, core.ErrTopicEmbedderUnavailable.Error()},
		{"tier7", testkit.TopicRequest{Op: testkit.TopicOpAdd, Owner: owner, Key: testkit.TopicKeyArg(keys[0]), Values: []string{oversized.Value}}, oversized.ValueError.Error()},
		{"tier8", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[0], keys[1]), core.TopicAliasConflictError(0).Error()},
		{"tier9", testkit.TopicRequest{Op: testkit.TopicOpAdd, Owner: owner, Key: testkit.TopicKeyArg(keys[len(keys)-1]), Values: []string{testkit.TopicAddValueFirst}}, core.TopicCapTopicsError(int64(len(keys)-1), int64(len(keys)-1)).Error()},
	}
	rows[len(rows)-2].r.Owner = owner
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if row.name == "tier9" {
				testkit.TopicsConfigWith(testkit.TopicsCapsSpec{MaxTopics: testkit.TopicsCap(int64(len(keys) - 1))}).Write(t, dir)
			}
			code, out, stderr := runBounded(t, logArgvTQ(t, dir, row.r, true)...)
			if code != 1 || out != "" || stderr != "recall: "+row.want+"\n" {
				t.Fatalf("%s actual refusal differs: exit=%d stderr=%s", row.name, code, stderr)
			}
			if len(logRowsTQ(t, dir)) != 0 {
				t.Fatal("admin config-error call wrote a log row")
			}
		})
	}
}

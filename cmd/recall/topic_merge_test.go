package main

// Merge CLI binding: positional presence, rejected flags, output ordering and
// shared description. The semantic assertions live in core and acceptance.
import (
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicMerge_ParseAndPresence(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	keys := testkit.TopicAddKeys(3)
	cmd := strings.Join(testkit.TopicCommand(testkit.TopicOpMerge), " ")
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"no keys", nil, core.ErrTopicIntoKeyRequired.Text()},
		{"one key", keys[:1], core.ErrTopicFromKeyRequired.Text()},
		{"too many", keys, cmd + ": too many arguments"},
	}
	for _, p := range []testkit.TopicParam{testkit.TopicParamValues, testkit.TopicParamAliases, testkit.TopicParamCursor, testkit.TopicParamK, testkit.TopicParamMaxTotal} {
		flag := testkit.TopicFlag(p)
		cases = append(cases, struct {
			name string
			args []string
			want string
		}{"undefined " + flag, []string{keys[0], keys[1], flag}, cmd + `: unknown flag; a value that begins with "-" goes after "--"`})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			code, out, stderr := runBounded(t, opArgvTT(testkit.TopicOpMerge, dir, declBotTT, tc.args...)...)
			assertRefusedTT(t, tc.name, code, out, stderr, tc.want, w)
		})
	}
}

func TestTopicMerge_TableAndJSON(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	keys := testkit.TopicAddKeys(3)
	for _, tc := range []struct {
		name       string
		into, from string
		seed       bool
		want       core.TopicMergeResult
	}{
		{"merged", keys[0], keys[1], true, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesMoved: 1, KeysMoved: 1}},
		{"same", keys[0], keys[0], true, core.TopicMergeResult{Outcome: core.TopicOutcomeSameTopic}},
		{"missing into", keys[2], keys[1], true, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingIntoKey}},
		{"missing from", keys[0], keys[2], true, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingFromKey}},
		{"missing both", keys[0], keys[1], false, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingBoth}},
	} {
		for _, asJSON := range []bool{false, true} {
			t.Run(fmt.Sprint(tc.name, "/", asJSON), func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				if tc.seed {
					for i, k := range keys[:2] {
						code, _, stderr := runBounded(t, opArgvTT(testkit.TopicOpAdd, dir, declBotTT, k, []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}[i])...)
						if code != 0 {
							t.Fatalf("seed: %s", stderr)
						}
					}
				}
				args := []string{tc.into, tc.from}
				if asJSON {
					args = append(args, testkit.TopicJSONFlag)
				}
				code, out, stderr := runBounded(t, opArgvTT(testkit.TopicOpMerge, dir, declBotTT, args...)...)
				if code != 0 || stderr != "" {
					t.Fatalf("exit %d stderr %q", code, stderr)
				}
				var want string
				if asJSON {
					b, err := core.EncodeTopicResult(tc.want)
					if err != nil {
						t.Fatal(err)
					}
					want = string(b) + "\n"
				} else {
					want = "outcome: " + tc.want.Outcome + "\n"
					if tc.want.Missing != "" {
						want += "missing: " + tc.want.Missing + "\n"
					}
					want += fmt.Sprintf("values moved: %d\nvalues collapsed: %d\nkeys moved: %d\n", tc.want.ValuesMoved, tc.want.ValuesCollapsed, tc.want.KeysMoved)
				}
				if out != want {
					t.Errorf("output %q; want %q", out, want)
				}
			})
		}
	}
}

func TestTopicMerge_Help(t *testing.T) {
	topicSecretsTT(t)
	code, out, stderr := runBounded(t, append(testkit.TopicCommand(testkit.TopicOpMerge), "--help")...)
	if code != 0 || stderr != "" || !strings.Contains(out, core.TopicMergeDescription()) {
		t.Fatal("long help does not contain core description")
	}
	code, out, stderr = runBounded(t, append(testkit.TopicGroupCommand(), "--help")...)
	if code != 0 || stderr != "" {
		t.Fatal("group help failed")
	}
	for _, op := range testkit.TopicOperations {
		if !strings.Contains(out, op.Command[1]) {
			t.Errorf("group help omits %s", op.Op)
		}
	}
}

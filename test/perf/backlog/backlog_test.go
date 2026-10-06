package backlog_test

// Unit tests for the seeded drain-backlog generator (SR-20 tooling).
//
// Covers, at small sizes only:
//   - determinism: the same seed gives the same plan, messages and
//     digest (in-process and against a pinned golden digest); a
//     different seed gives different content with the same counts;
//   - sizing: the even split with the remainder going to the first
//     conversations, edge sizes, the 50,000-over-50 defaults (asserted
//     on the plan, never generated), and the refused sizes;
//   - shape: placeholder IDs, per-conversation author pools, strictly
//     increasing timestamps within a conversation;
//   - the Epic 13 extension points: Attrs fold into the digest, editing
//     one conversation leaves the others' messages alone, and an edited
//     plan with an unusable shape is refused;
//   - Write: output only inside the given directory, one pending embed
//     and one pending chunk row per message, and refusal of a non-empty,
//     non-directory or production target (the default state directory,
//     RECALL_STATE_DIR, serve.state_dir from the supervisor config, and
//     an unloadable supervisor config), with every production path
//     pinned to a test-owned directory;
//   - the connector shape's membership (Epic 13 T5, SR-20): the same
//     seed gives the same memberships, Digest and MembershipDigest and a
//     different seed different ones; MembershipDigest covers the
//     membership alone; the caller is a member of exactly
//     CallerConversations conversations; the 50,000 / 50 / 10 defaults
//     (asserted on the plan, never generated); placeholder-shaped
//     instance, poster, conversation and caller IDs; QueryTexts and
//     SyntheticVector determinism; the refused connector parameters and
//     edits;
//   - the connector shape's Write, at a small size: the written corpus
//     is query-ready (nothing pending), every conversation's snapshot is
//     complete and successful at ObservedAt, and the caller resolves as
//     accepted through the caller gate on a resolved deployment and sees
//     exactly its conversations' messages.
//
// Does not cover the drain itself (test/acceptance's drain-tooling
// smoke test) or the overhead measurement over the connector corpus
// (the release-tagged test/acceptance/visibility_overhead_perf_test.go).

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/test/perf/backlog"
	"github.com/gabemahoney/recall/testkit"
)

// testModelID is the embedding model ID the Write tests record.
const testModelID = "example-org/drain-backlog-test-model"

// The placeholder ID prefixes every generated conversation and author
// carries (REQ-0: no real workspace, channel or user IDs).
const (
	placeholderChannelPrefix = "C0EXAMPLE"
	placeholderUserPrefix    = "U0EXAMPLE"
)

// goldenParams and goldenDigest pin one small backlog's digest. The
// generator promises the same content for a seed on any machine and
// any Go release; an in-process comparison cannot catch a dependency on
// the toolchain or the environment, this can. If a deliberate change to
// the generated shape breaks it, bump the generator's digest version
// and update the digest here.
var goldenParams = backlog.Params{Seed: 7, Messages: 12, Conversations: 3}

const goldenDigest = "sha256:af40ee498af1698c81515e35e29fab9585095d7456eb633da942ae57c726377f"

// plan builds the plan for p or fails the test.
func plan(t *testing.T, p backlog.Params) *backlog.Plan {
	t.Helper()
	pl, err := backlog.NewPlan(p)
	if err != nil {
		t.Fatalf("NewPlan(%+v): %v", p, err)
	}
	return pl
}

// digest returns the plan's Summary or fails the test.
func digest(t *testing.T, pl *backlog.Plan) backlog.Summary {
	t.Helper()
	s, err := pl.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return s
}

// event is one generated message, as the tests compare them.
type event struct {
	conv string
	item ingest.NewItem
}

// events collects every generated message of the plan, in order.
func events(t *testing.T, pl *backlog.Plan) []event {
	t.Helper()
	var out []event
	if err := pl.Each(func(c *backlog.Conversation, ev ingest.Event) error {
		out = append(out, event{conv: c.ID, item: *ev.NewItem})
		return nil
	}); err != nil {
		t.Fatalf("Each: %v", err)
	}
	return out
}

func TestDefaults_Are50000MessagesOver50Conversations(t *testing.T) {
	t.Parallel()
	if backlog.DefaultMessages != 50_000 || backlog.DefaultConversations != 50 {
		t.Fatalf("defaults = %d messages over %d conversations; want 50000 over 50",
			backlog.DefaultMessages, backlog.DefaultConversations)
	}
	// The zero Params plan is the default size. Only the plan is built:
	// no message is generated and nothing is written.
	pl := plan(t, backlog.Params{})
	if len(pl.Conversations) != 50 || pl.MessageCount() != 50_000 {
		t.Fatalf("zero Params plan: %d conversations, %d messages; want 50, 50000", len(pl.Conversations), pl.MessageCount())
	}
	for _, c := range pl.Conversations {
		if c.Messages != 1000 {
			t.Fatalf("zero Params plan: conversation %s has %d messages; want 1000", c.ID, c.Messages)
		}
	}
	if pl.Seed != 0 {
		t.Fatalf("zero Params plan seed = %d; want 0 (Seed is used as given)", pl.Seed)
	}
}

func TestDigest_SameSeedSameContent(t *testing.T) {
	t.Parallel()
	for _, p := range []backlog.Params{
		{Seed: 1, Messages: 40, Conversations: 4},
		{Seed: 0, Messages: 7, Conversations: 3},
		{Seed: 1 << 63, Messages: 1, Conversations: 1},
	} {
		a, b := plan(t, p), plan(t, p)
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("%+v: two plans differ:\n%+v\n%+v", p, a, b)
		}
		if ea, eb := events(t, a), events(t, b); !reflect.DeepEqual(ea, eb) {
			t.Fatalf("%+v: two generations differ", p)
		}
		sa, sb := digest(t, a), digest(t, b)
		if sa != sb {
			t.Fatalf("%+v: summaries differ: %+v vs %+v", p, sa, sb)
		}
		if !strings.HasPrefix(sa.Digest, "sha256:") || len(sa.Digest) != len("sha256:")+64 {
			t.Fatalf("%+v: digest %q is not sha256:<64 hex>", p, sa.Digest)
		}
		if sa.Seed != p.Seed || sa.Messages != p.Messages || sa.Conversations != p.Conversations {
			t.Fatalf("%+v: summary %+v does not report the requested seed and sizes", p, sa)
		}
		if sa.PendingEmbed != 0 || sa.PendingChunk != 0 || sa.StateDir != "" {
			t.Fatalf("%+v: Digest summary %+v reports written state; it writes nothing", p, sa)
		}
	}
}

func TestDigest_MatchesGolden(t *testing.T) {
	t.Parallel()
	if got := digest(t, plan(t, goldenParams)).Digest; got != goldenDigest {
		t.Fatalf("digest of %+v = %s; want the pinned %s (the generator's output changed)", goldenParams, got, goldenDigest)
	}
}

func TestDigest_DifferentSeedDifferentContentSameCounts(t *testing.T) {
	t.Parallel()
	p1 := backlog.Params{Seed: 1, Messages: 30, Conversations: 3}
	p2 := p1
	p2.Seed = 2
	a, b := plan(t, p1), plan(t, p2)
	sa, sb := digest(t, a), digest(t, b)
	if sa.Digest == sb.Digest {
		t.Fatalf("seeds 1 and 2 give the same digest %s", sa.Digest)
	}
	if sa.Messages != sb.Messages || sa.Conversations != sb.Conversations {
		t.Fatalf("seeds 1 and 2 give different counts: %+v vs %+v", sa, sb)
	}
	ea, eb := events(t, a), events(t, b)
	same := 0
	for i := range ea {
		if ea[i].item.Text == eb[i].item.Text {
			same++
		}
	}
	if same == len(ea) {
		t.Fatalf("seeds 1 and 2 generate identical message text")
	}
}

func TestNewPlan_SplitsMessagesEvenlyRemainderFirst(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name                    string
		messages, conversations int
		want                    []int
	}{
		{"even split", 9, 3, []int{3, 3, 3}},
		{"remainder of one", 10, 3, []int{4, 3, 3}},
		{"largest remainder", 11, 4, []int{3, 3, 3, 2}},
		{"one message each", 5, 5, []int{1, 1, 1, 1, 1}},
		{"single conversation", 7, 1, []int{7}},
		{"single message", 1, 1, []int{1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pl := plan(t, backlog.Params{Seed: 3, Messages: tc.messages, Conversations: tc.conversations})
			got := make([]int, len(pl.Conversations))
			for i, c := range pl.Conversations {
				got[i] = c.Messages
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("plan split = %v; want %v", got, tc.want)
			}
			// The generated messages agree with the plan.
			perConv := map[string]int{}
			for _, ev := range events(t, pl) {
				perConv[ev.conv]++
			}
			for _, c := range pl.Conversations {
				if perConv[c.ID] != c.Messages {
					t.Fatalf("conversation %s generated %d messages; plan says %d", c.ID, perConv[c.ID], c.Messages)
				}
			}
			s := digest(t, pl)
			if s.Messages != tc.messages || s.Conversations != tc.conversations {
				t.Fatalf("summary counts %d messages over %d conversations; want %d over %d",
					s.Messages, s.Conversations, tc.messages, tc.conversations)
			}
		})
	}
}

func TestNewPlan_RefusesUnusableSizes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		p    backlog.Params
		want string
	}{
		{"fewer messages than conversations", backlog.Params{Messages: 3, Conversations: 5}, "at least Conversations"},
		{"fewer messages than the default conversations", backlog.Params{Messages: backlog.DefaultConversations - 1}, "at least Conversations"},
		{"negative messages", backlog.Params{Messages: -1, Conversations: 1}, "Messages"},
		{"negative conversations", backlog.Params{Messages: 1, Conversations: -1}, "Conversations"},
		{"negative authors per conversation", backlog.Params{Messages: 1, Conversations: 1, AuthorsPerConversation: -1}, "AuthorsPerConversation"},
		{"negative author pool", backlog.Params{Messages: 1, Conversations: 1, AuthorPool: -1}, "AuthorPool"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pl, err := backlog.NewPlan(tc.p)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewPlan(%+v) = %v, %v; want an error naming %q", tc.p, pl, err, tc.want)
			}
		})
	}
}

func TestPlan_ShapeAuthorsIDsAndTimestamps(t *testing.T) {
	t.Parallel()
	pl := plan(t, backlog.Params{Seed: 5, Messages: 60, Conversations: 3, AuthorsPerConversation: 4, AuthorPool: 10})
	ids := map[string]bool{}
	authorsOf := map[string]map[string]bool{}
	for _, c := range pl.Conversations {
		if ids[c.ID] {
			t.Fatalf("conversation ID %s appears twice", c.ID)
		}
		ids[c.ID] = true
		if !strings.HasPrefix(c.ID, placeholderChannelPrefix) {
			t.Fatalf("conversation ID %q is not a placeholder (%s...)", c.ID, placeholderChannelPrefix)
		}
		if c.Kind.IsDM() {
			t.Fatalf("conversation %s is a DM", c.ID)
		}
		set := map[string]bool{}
		for _, a := range c.Authors {
			if !strings.HasPrefix(a, placeholderUserPrefix) {
				t.Fatalf("conversation %s author %q is not a placeholder (%s...)", c.ID, a, placeholderUserPrefix)
			}
			set[a] = true
		}
		if len(c.Authors) != 4 || len(set) != 4 {
			t.Fatalf("conversation %s authors %v; want 4 distinct", c.ID, c.Authors)
		}
		authorsOf[c.ID] = set
	}
	last := map[string]time.Time{}
	for _, ev := range events(t, pl) {
		if ev.item.Source != backlog.Source {
			t.Fatalf("message %s source %q; want %q", ev.item.ExternalID, ev.item.Source, backlog.Source)
		}
		if ev.item.Scope != ev.conv {
			t.Fatalf("message %s scope %q; want its conversation %q", ev.item.ExternalID, ev.item.Scope, ev.conv)
		}
		if !authorsOf[ev.conv][ev.item.Author] {
			t.Fatalf("message %s author %q is not in conversation %s's pool", ev.item.ExternalID, ev.item.Author, ev.conv)
		}
		if prev, ok := last[ev.conv]; ok && !ev.item.Timestamp.After(prev) {
			t.Fatalf("conversation %s: timestamp %s does not follow %s", ev.conv, ev.item.Timestamp, prev)
		}
		last[ev.conv] = ev.item.Timestamp
		if strings.TrimSpace(ev.item.Text) == "" {
			t.Fatalf("message %s has empty text", ev.item.ExternalID)
		}
	}

	// A conversation's author pool is capped at the whole pool.
	capped := plan(t, backlog.Params{Seed: 5, Messages: 2, Conversations: 2, AuthorsPerConversation: 9, AuthorPool: 3})
	for _, c := range capped.Conversations {
		if len(c.Authors) != 3 {
			t.Fatalf("pool of 3, 9 per conversation: conversation %s has %d authors; want 3", c.ID, len(c.Authors))
		}
	}
}

func TestPlan_ExtensionEdits(t *testing.T) {
	t.Parallel()
	p := backlog.Params{Seed: 11, Messages: 20, Conversations: 4}

	t.Run("attrs fold into the digest", func(t *testing.T) {
		t.Parallel()
		base := digest(t, plan(t, p)).Digest
		edited := plan(t, p)
		edited.Conversations[2].Attrs["membership"] = "example"
		if got := digest(t, edited).Digest; got == base {
			t.Fatalf("setting an attribute left the digest at %s", base)
		}
	})

	t.Run("dropping a conversation leaves the others' messages alone", func(t *testing.T) {
		t.Parallel()
		byConv := func(evs []event) map[string][]event {
			m := map[string][]event{}
			for _, e := range evs {
				m[e.conv] = append(m[e.conv], e)
			}
			return m
		}
		full := plan(t, p)
		before := byConv(events(t, full))
		dropped := full.Conversations[0].ID
		trimmed := plan(t, p)
		trimmed.Conversations = trimmed.Conversations[1:]
		after := byConv(events(t, trimmed))
		if _, ok := after[dropped]; ok {
			t.Fatalf("dropped conversation %s still generated messages", dropped)
		}
		for id, evs := range after {
			if !reflect.DeepEqual(evs, before[id]) {
				t.Fatalf("conversation %s changed when another conversation was dropped", id)
			}
		}
	})

	refusals := []struct {
		name string
		edit func(pl *backlog.Plan)
	}{
		{"duplicate index", func(pl *backlog.Plan) { pl.Conversations[1].Index = pl.Conversations[0].Index }},
		{"negative index", func(pl *backlog.Plan) { pl.Conversations[0].Index = -1 }},
		{"duplicate ID", func(pl *backlog.Plan) { pl.Conversations[1].ID = pl.Conversations[0].ID }},
		{"empty ID", func(pl *backlog.Plan) { pl.Conversations[0].ID = "" }},
		{"DM conversation", func(pl *backlog.Plan) { pl.Conversations[0].Kind = slack.KindDM }},
		{"messages without authors", func(pl *backlog.Plan) { pl.Conversations[0].Authors = nil }},
		{"negative message count", func(pl *backlog.Plan) { pl.Conversations[0].Messages = -1 }},
	}
	for _, tc := range refusals {
		t.Run("refuses "+tc.name, func(t *testing.T) {
			t.Parallel()
			pl := plan(t, p)
			tc.edit(pl)
			if _, err := pl.Digest(); err == nil {
				t.Fatalf("Digest of a plan with a %s succeeded; want a refusal", tc.name)
			}
			// Write validates before it touches the target.
			target := filepath.Join(t.TempDir(), "never-created")
			if _, err := pl.Write(context.Background(), target, backlog.WriteOptions{EmbeddingModelID: testModelID}); err == nil {
				t.Fatalf("Write of a plan with a %s succeeded; want a refusal", tc.name)
			}
			assertAbsent(t, target)
		})
	}
}

func TestWrite_SmallBacklogInsideTargetOnly(t *testing.T) {
	testkit.PinProductionPaths(t)
	p := backlog.Params{Seed: 9, Messages: 25, Conversations: 4}
	want := digest(t, plan(t, p))

	parent := t.TempDir()
	target := filepath.Join(parent, "drain-state")
	got, err := backlog.Generate(context.Background(), target, p, backlog.WriteOptions{EmbeddingModelID: "  " + testModelID + "\t"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if got.Digest != want.Digest || got.Messages != 25 || got.Conversations != 4 || got.Seed != 9 {
		t.Fatalf("Generate summary %+v; want digest %s and 25 messages over 4 conversations, seed 9", got, want.Digest)
	}
	if got.PendingEmbed != 25 || got.PendingChunk != 25 {
		t.Fatalf("pending embed %d, chunk %d; want one of each per message (25)", got.PendingEmbed, got.PendingChunk)
	}
	if got.StateDir != target {
		t.Fatalf("summary StateDir %q; want %q", got.StateDir, target)
	}

	// Nothing beside the target in its parent.
	if names := dirNames(t, parent); !reflect.DeepEqual(names, []string{"drain-state"}) {
		t.Fatalf("parent holds %v; want only the target", names)
	}
	// Inside: the model config and the database (with any SQLite
	// sidecar files), nothing else.
	for _, n := range dirNames(t, target) {
		if n != filepath.Base(config.ModelConfigPath(target)) && !strings.HasPrefix(n, config.DBFileName) {
			t.Fatalf("target holds unexpected entry %q", n)
		}
	}
	body, err := os.ReadFile(config.ModelConfigPath(target))
	if err != nil {
		t.Fatalf("read model config: %v", err)
	}
	if !strings.Contains(string(body), "embedding_model: \""+testModelID+"\"") {
		t.Fatalf("model config %q does not name the trimmed model ID %q", body, testModelID)
	}
	if _, err := os.Stat(filepath.Join(target, config.DBFileName)); err != nil {
		t.Fatalf("database not written: %v", err)
	}
}

func TestWrite_AcceptsAnEmptyExistingDirectory(t *testing.T) {
	testkit.PinProductionPaths(t)
	target := t.TempDir()
	got, err := backlog.Generate(context.Background(), target, backlog.Params{Seed: 2, Messages: 3, Conversations: 1},
		backlog.WriteOptions{EmbeddingModelID: testModelID})
	if err != nil {
		t.Fatalf("Generate into an empty directory: %v", err)
	}
	if got.PendingEmbed != 3 || got.PendingChunk != 3 {
		t.Fatalf("pending embed %d, chunk %d; want 3 and 3", got.PendingEmbed, got.PendingChunk)
	}
}

func TestWrite_RefusesTarget(t *testing.T) {
	small := backlog.Params{Seed: 1, Messages: 2, Conversations: 1}
	cases := []struct {
		name string
		// setup pins the environment and returns the target, and whether
		// the target existed before Write (so it must be left as found).
		setup   func(t *testing.T, pp testkit.ProductionPaths) (target string, existed bool)
		modelID string
		want    string
	}{
		{
			name: "non-empty directory",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				dir := t.TempDir()
				writeFile(t, filepath.Join(dir, "keep"))
				return dir, true
			},
			want: "not empty",
		},
		{
			name: "a file",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				f := filepath.Join(t.TempDir(), "plain-file")
				writeFile(t, f)
				return f, true
			},
			want: "not a directory",
		},
		{
			name: "missing parent",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				return filepath.Join(t.TempDir(), "absent", "drain-state"), false
			},
			want: "create state directory",
		},
		{
			name: "empty embedding model ID",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				return filepath.Join(t.TempDir(), "drain-state"), false
			},
			modelID: " ",
			want:    "EmbeddingModelID",
		},
		{
			name: "multi-line embedding model ID",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				return filepath.Join(t.TempDir(), "drain-state"), false
			},
			modelID: "a\nb",
			want:    "EmbeddingModelID",
		},
		{
			name: "the default production state directory",
			setup: func(t *testing.T, pp testkit.ProductionPaths) (string, bool) {
				return pp.DefaultStateDir, false
			},
			want: "production state directory",
		},
		{
			name: "inside the default production state directory",
			setup: func(t *testing.T, pp testkit.ProductionPaths) (string, bool) {
				return filepath.Join(pp.DefaultStateDir, "drain-state"), false
			},
			want: "production state directory",
		},
		{
			name: "a directory containing the default production state directory",
			setup: func(t *testing.T, pp testkit.ProductionPaths) (string, bool) {
				return pp.DataHome, true
			},
			want: "production state directory",
		},
		{
			name: "the HOME-based default when XDG_DATA_HOME is unset",
			setup: func(t *testing.T, pp testkit.ProductionPaths) (string, bool) {
				t.Setenv("XDG_DATA_HOME", "")
				return filepath.Join(pp.Home, ".local", "share", "recall", "drain-state"), false
			},
			want: "production state directory",
		},
		{
			name: "a symlink to the default production state directory",
			setup: func(t *testing.T, pp testkit.ProductionPaths) (string, bool) {
				if err := os.MkdirAll(pp.DefaultStateDir, 0o755); err != nil {
					t.Fatal(err)
				}
				link := filepath.Join(t.TempDir(), "link")
				if err := os.Symlink(pp.DefaultStateDir, link); err != nil {
					t.Fatal(err)
				}
				return link, true
			},
			want: "production state directory",
		},
		{
			name: "RECALL_STATE_DIR",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				env := filepath.Join(t.TempDir(), "env-state")
				t.Setenv(config.StateDirEnvVar, env)
				return env, false
			},
			want: "production state directory",
		},
		{
			name: "a directory containing RECALL_STATE_DIR",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				root := t.TempDir()
				t.Setenv(config.StateDirEnvVar, filepath.Join(root, "a", "b", "env-state"))
				return filepath.Join(root, "a"), false
			},
			want: "production state directory",
		},
		{
			name: "inside serve.state_dir from the supervisor config",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				fx := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantFull)
				fx.Setenv(t)
				if fx.StateDir == "" {
					t.Fatal("the full supervisor config variant writes no serve.state_dir")
				}
				return filepath.Join(fx.StateDir, "drain-state"), false
			},
			want: "production state directory",
		},
		{
			name: "any target while the supervisor config does not load",
			setup: func(t *testing.T, _ testkit.ProductionPaths) (string, bool) {
				fx := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantUnparsable)
				fx.Setenv(t)
				return filepath.Join(t.TempDir(), "drain-state"), false
			},
			want: "does not load",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pp := testkit.PinProductionPaths(t)
			target, existed := tc.setup(t, pp)
			var before []string
			if existed {
				before = dirNamesIfDir(t, target)
			}
			modelID := tc.modelID
			if modelID == "" {
				modelID = testModelID
			}
			_, err := backlog.Generate(context.Background(), target, small, backlog.WriteOptions{EmbeddingModelID: modelID})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Generate into %s = %v; want a refusal naming %q", target, err, tc.want)
			}
			if !existed {
				assertAbsent(t, target)
			} else if after := dirNamesIfDir(t, target); !reflect.DeepEqual(after, before) {
				t.Fatalf("refused target changed: before %v, after %v", before, after)
			}
		})
	}
}

// writeFile creates path with a little content.
func writeFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// dirNames lists dir's entries, sorted.
func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	sort.Strings(names)
	return names
}

// dirNamesIfDir lists path's entries when it is a directory, else nil.
func dirNamesIfDir(t *testing.T, path string) []string {
	t.Helper()
	if info, err := os.Stat(path); err != nil || !info.IsDir() {
		return nil
	}
	return dirNames(t, path)
}

// assertAbsent fails the test when path exists.
func assertAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("%s exists after a refusal (stat err %v); nothing may be created", path, err)
	}
}

// ---------------------------------------------------------------------
// The connector shape (Epic 13 T5, SR-20): membership, the caller and
// the query-ready Write. Small plans only; the defaults are asserted on
// the plan, never generated.
// ---------------------------------------------------------------------

// placeholderInstance is the connector instance every connector plan
// uses by default (REQ-0: the placeholder instance name).
const placeholderInstance = "work"

// smallConnector is a small connector plan: 8 conversations of 6
// messages, the caller a member of 3.
var smallConnector = backlog.Params{
	Shape: backlog.ShapeConnector, Seed: 21, Messages: 48, Conversations: 8,
	CallerConversations: 3, AuthorPool: 12, AuthorsPerConversation: 3,
}

// connectorMessages collects every generated message of a connector
// plan, in order, keyed by nothing: the conversation ID rides on the
// message.
func connectorMessages(t *testing.T, pl *backlog.Plan) []backlog.ConnectorMessage {
	t.Helper()
	var out []backlog.ConnectorMessage
	if err := pl.EachConnectorMessage(func(_ *backlog.Conversation, m backlog.ConnectorMessage) error {
		out = append(out, m)
		return nil
	}); err != nil {
		t.Fatalf("EachConnectorMessage: %v", err)
	}
	return out
}

// isCallerNative reports whether id is the caller's placeholder native
// ID: the author prefix numbered 0, zero-padded.
func isCallerNative(id string) bool {
	rest, ok := strings.CutPrefix(id, placeholderUserPrefix)
	return ok && rest != "" && strings.Trim(rest, "0") == ""
}

func TestConnector_DefaultsAre50000Over50WithCallerIn10(t *testing.T) {
	t.Parallel()
	if backlog.DefaultCallerConversations != 10 || backlog.DefaultInstance != placeholderInstance {
		t.Fatalf("connector defaults: caller in %d conversations of instance %q; want 10 of %q",
			backlog.DefaultCallerConversations, backlog.DefaultInstance, placeholderInstance)
	}
	// Only the plan is built: no message is drawn, nothing is written.
	pl := plan(t, backlog.Params{Shape: backlog.ShapeConnector})
	if len(pl.Conversations) != 50 || pl.MessageCount() != 50_000 {
		t.Fatalf("zero connector Params plan: %d conversations, %d messages; want 50, 50000", len(pl.Conversations), pl.MessageCount())
	}
	if got := pl.CallerConversationIDs(); len(got) != 10 {
		t.Fatalf("zero connector Params plan: the caller is a member of %d conversations %v; want 10", len(got), got)
	}
	if pl.Connector == nil || pl.Connector.Instance != placeholderInstance {
		t.Fatalf("zero connector Params plan: connector %+v; want instance %q", pl.Connector, placeholderInstance)
	}
	if want := placeholderInstance + ":" + placeholderUserPrefix + "000"; pl.CallerPosterID() != want {
		t.Fatalf("zero connector Params plan: caller %q; want %q", pl.CallerPosterID(), want)
	}
	if got, want := len(pl.Connector.Posters), backlog.DefaultAuthorPool+1; got != want {
		t.Fatalf("zero connector Params plan: %d posters; want the author pool plus the caller (%d)", got, want)
	}
}

func TestConnector_CallerIsMemberOfExactlyTheConfiguredCount(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		p    backlog.Params
		want int
	}{
		{"one", backlog.Params{Shape: backlog.ShapeConnector, Seed: 3, Messages: 24, Conversations: 6, CallerConversations: 1}, 1},
		{"three of eight", smallConnector, 3},
		{"every conversation", backlog.Params{Shape: backlog.ShapeConnector, Seed: 4, Messages: 10, Conversations: 5, CallerConversations: 5}, 5},
		{"zero means the default of 10", backlog.Params{Shape: backlog.ShapeConnector, Seed: 5, Messages: 24, Conversations: 12}, 10},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pl := plan(t, tc.p)
			caller := pl.Connector.Caller
			ids := pl.CallerConversationIDs()
			if len(ids) != tc.want || !slices.IsSorted(ids) || len(slices.Compact(slices.Clone(ids))) != len(ids) {
				t.Fatalf("caller conversations %v; want %d distinct, ascending", ids, tc.want)
			}
			for _, c := range pl.Conversations {
				wantMembers := slices.Clone(c.Authors)
				if slices.Contains(ids, c.ID) {
					wantMembers = append(wantMembers, caller)
				}
				slices.Sort(wantMembers)
				if !slices.Equal(c.Members, wantMembers) {
					t.Fatalf("conversation %s members %v; want its authors plus the caller iff listed (%v)", c.ID, c.Members, wantMembers)
				}
			}
			s := digest(t, pl)
			if s.CallerConversations != tc.want || s.Shape != backlog.ShapeConnector || s.CallerPosterID != pl.CallerPosterID() {
				t.Fatalf("summary %+v; want shape %q, caller %s in %d conversations", s, backlog.ShapeConnector, pl.CallerPosterID(), tc.want)
			}
			for _, m := range connectorMessages(t, pl) {
				if m.Message.AuthorID == caller {
					t.Fatalf("message %s is by the caller; the caller posts nothing", m.ExternalID)
				}
			}
		})
	}
}

func TestConnector_SameSeedSameMembershipDifferentSeedDifferent(t *testing.T) {
	t.Parallel()
	a, b := plan(t, smallConnector), plan(t, smallConnector)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("two plans of %+v differ", smallConnector)
	}
	if ma, mb := connectorMessages(t, a), connectorMessages(t, b); !reflect.DeepEqual(ma, mb) {
		t.Fatalf("two generations of %+v differ", smallConnector)
	}
	sa, sb := digest(t, a), digest(t, b)
	if sa != sb {
		t.Fatalf("summaries differ: %+v vs %+v", sa, sb)
	}
	for _, d := range []string{sa.Digest, sa.MembershipDigest} {
		if !strings.HasPrefix(d, "sha256:") || len(d) != len("sha256:")+64 {
			t.Fatalf("digest %q is not sha256:<64 hex>", d)
		}
	}
	if sa.Digest == sa.MembershipDigest {
		t.Fatalf("Digest and MembershipDigest are both %s; MembershipDigest hashes the membership alone", sa.Digest)
	}

	other := smallConnector
	other.Seed++
	so := digest(t, plan(t, other))
	if so.MembershipDigest == sa.MembershipDigest || so.Digest == sa.Digest {
		t.Fatalf("seeds %d and %d: membership digests %s / %s, digests %s / %s; want both to differ",
			smallConnector.Seed, other.Seed, sa.MembershipDigest, so.MembershipDigest, sa.Digest, so.Digest)
	}
	if so.Messages != sa.Messages || so.Conversations != sa.Conversations || so.CallerConversations != sa.CallerConversations {
		t.Fatalf("seeds %d and %d give different counts: %+v vs %+v", smallConnector.Seed, other.Seed, sa, so)
	}
}

func TestConnector_MembershipDigestCoversMembershipAlone(t *testing.T) {
	t.Parallel()
	base := digest(t, plan(t, smallConnector))
	cases := []struct {
		name string
		edit func(t *testing.T, pl *backlog.Plan)
		// membershipChanges: MembershipDigest must change (else stay).
		membershipChanges   bool
		callerConversations int
	}{
		{"the caller leaves a conversation", func(t *testing.T, pl *backlog.Plan) {
			id := pl.CallerConversationIDs()[0]
			for i := range pl.Conversations {
				if c := &pl.Conversations[i]; c.ID == id {
					c.Members = slices.DeleteFunc(c.Members, func(m string) bool { return m == pl.Connector.Caller })
				}
			}
		}, true, smallConnector.CallerConversations - 1},
		{"another poster joins a conversation", func(t *testing.T, pl *backlog.Plan) {
			c := &pl.Conversations[0]
			for _, p := range pl.Connector.Posters {
				if p.ID != pl.Connector.Caller && !slices.Contains(c.Members, p.ID) {
					c.Members = append(c.Members, p.ID)
					slices.Sort(c.Members)
					return
				}
			}
			t.Fatal("premise: every poster is already a member of the first conversation")
		}, true, smallConnector.CallerConversations},
		{"a conversation is renamed", func(t *testing.T, pl *backlog.Plan) {
			pl.Conversations[0].Name += "-renamed"
		}, false, smallConnector.CallerConversations},
		{"a conversation attribute is set", func(t *testing.T, pl *backlog.Plan) {
			pl.Conversations[0].Attrs["example"] = "set"
		}, false, smallConnector.CallerConversations},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pl := plan(t, smallConnector)
			tc.edit(t, pl)
			got := digest(t, pl)
			if got.Digest == base.Digest {
				t.Fatalf("the edit left Digest at %s", base.Digest)
			}
			if changed := got.MembershipDigest != base.MembershipDigest; changed != tc.membershipChanges {
				t.Fatalf("MembershipDigest changed = %t; want %t", changed, tc.membershipChanges)
			}
			if got.CallerConversations != tc.callerConversations {
				t.Fatalf("caller conversations %d; want %d", got.CallerConversations, tc.callerConversations)
			}
		})
	}
}

func TestConnector_PlaceholderShapedIDs(t *testing.T) {
	t.Parallel()
	pl := plan(t, smallConnector)
	cp := pl.Connector
	if cp.Instance != placeholderInstance {
		t.Fatalf("instance %q; want the placeholder %q", cp.Instance, placeholderInstance)
	}
	if !isCallerNative(cp.Caller) {
		t.Fatalf("caller %q is not the placeholder %s numbered 0", cp.Caller, placeholderUserPrefix)
	}
	if want, err := ident.PosterID(placeholderInstance, cp.Caller); err != nil || pl.CallerPosterID() != want {
		t.Fatalf("CallerPosterID %q; want %q (%v)", pl.CallerPosterID(), want, err)
	}
	names := map[string]string{}
	for _, p := range cp.Posters {
		if !strings.HasPrefix(p.ID, placeholderUserPrefix) || !p.IsBot || p.Name == "" {
			t.Fatalf("poster %+v; want a placeholder %s... bot with a name", p, placeholderUserPrefix)
		}
		names[p.ID] = p.Name
	}
	if cp.Posters[0].ID != cp.Caller {
		t.Fatalf("first poster %q; want the caller %q first", cp.Posters[0].ID, cp.Caller)
	}
	for _, c := range pl.Conversations {
		if !strings.HasPrefix(c.ID, placeholderChannelPrefix) {
			t.Fatalf("conversation %q is not a placeholder (%s...)", c.ID, placeholderChannelPrefix)
		}
	}
	seen := map[string]bool{}
	for _, m := range connectorMessages(t, pl) {
		want, err := ident.ExternalID(m.Message.ConversationID, m.Message.ID)
		if err != nil || m.ExternalID != want || seen[m.ExternalID] {
			t.Fatalf("message external ID %q; want a unique %q (%v)", m.ExternalID, want, err)
		}
		seen[m.ExternalID] = true
		if m.Message.Kind != ingest.MessageNew || m.Message.AuthorName != names[m.Message.AuthorID] {
			t.Fatalf("message %s: kind %q, author name %q; want a new message named for its poster (%q)",
				m.ExternalID, m.Message.Kind, m.Message.AuthorName, names[m.Message.AuthorID])
		}
	}
}

func TestConnector_RefusesUnusableParamsAndEdits(t *testing.T) {
	t.Parallel()
	params := []struct {
		name string
		p    backlog.Params
		want string
	}{
		{"caller in more conversations than exist", backlog.Params{Shape: backlog.ShapeConnector, Messages: 4, Conversations: 2, CallerConversations: 3}, "must not exceed Conversations"},
		{"negative caller conversations", backlog.Params{Shape: backlog.ShapeConnector, Messages: 4, Conversations: 2, CallerConversations: -1}, "CallerConversations"},
		{"invalid instance name", backlog.Params{Shape: backlog.ShapeConnector, Messages: 4, Conversations: 2, Instance: "Not Valid"}, "Instance"},
		{"instance on the legacy shape", backlog.Params{Messages: 4, Conversations: 2, Instance: placeholderInstance}, "ShapeConnector only"},
		{"caller conversations on the legacy shape", backlog.Params{Messages: 4, Conversations: 2, CallerConversations: 1}, "ShapeConnector only"},
		{"unknown shape", backlog.Params{Messages: 4, Conversations: 2, Shape: "elsewhere"}, "unknown Shape"},
	}
	for _, tc := range params {
		t.Run("refuses "+tc.name, func(t *testing.T) {
			t.Parallel()
			if pl, err := backlog.NewPlan(tc.p); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewPlan(%+v) = %v, %v; want an error naming %q", tc.p, pl, err, tc.want)
			}
		})
	}

	edits := []struct {
		name string
		edit func(pl *backlog.Plan)
	}{
		{"a member who is no reported poster", func(pl *backlog.Plan) {
			pl.Conversations[0].Members = append(pl.Conversations[0].Members, placeholderUserPrefix+"99999")
		}},
		{"members out of order", func(pl *backlog.Plan) { slices.Reverse(pl.Conversations[0].Members) }},
		{"an author who is no reported poster", func(pl *backlog.Plan) {
			pl.Conversations[0].Authors[0] = placeholderUserPrefix + "99999"
		}},
		{"a caller who is no reported poster", func(pl *backlog.Plan) { pl.Connector.Caller = placeholderUserPrefix + "99999" }},
		{"a poster reported twice", func(pl *backlog.Plan) {
			pl.Connector.Posters = append(pl.Connector.Posters, pl.Connector.Posters[1])
		}},
	}
	for _, tc := range edits {
		t.Run("refuses an edit with "+tc.name, func(t *testing.T) {
			t.Parallel()
			pl := plan(t, smallConnector)
			tc.edit(pl)
			if _, err := pl.Digest(); err == nil {
				t.Fatal("Digest succeeded; want a refusal")
			}
			target := filepath.Join(t.TempDir(), "never-created")
			if _, err := pl.Write(context.Background(), target, backlog.WriteOptions{EmbeddingModelID: testModelID}); err == nil {
				t.Fatal("Write succeeded; want a refusal")
			}
			assertAbsent(t, target)
		})
	}

	t.Run("refuses members on a legacy plan", func(t *testing.T) {
		t.Parallel()
		pl := plan(t, backlog.Params{Seed: 1, Messages: 4, Conversations: 2})
		pl.Conversations[0].Members = []string{pl.Conversations[0].Authors[0]}
		if _, err := pl.Digest(); err == nil || !strings.Contains(err.Error(), "connector shape only") {
			t.Fatalf("Digest = %v; want a refusal naming the connector shape", err)
		}
	})

	t.Run("each walk refuses the other shape", func(t *testing.T) {
		t.Parallel()
		legacy := plan(t, backlog.Params{Seed: 1, Messages: 4, Conversations: 2})
		conn := plan(t, smallConnector)
		noop := func(*backlog.Conversation, backlog.ConnectorMessage) error { return nil }
		if err := legacy.EachConnectorMessage(noop); err == nil {
			t.Error("EachConnectorMessage over a legacy plan succeeded")
		}
		if err := conn.Each(func(*backlog.Conversation, ingest.Event) error { return nil }); err == nil {
			t.Error("Each over a connector plan succeeded")
		}
		if _, err := legacy.QueryTexts(1); err == nil {
			t.Error("QueryTexts over a legacy plan succeeded")
		}
		if legacy.CallerConversationIDs() != nil || legacy.CallerPosterID() != "" {
			t.Errorf("legacy plan reports a caller: %v, %q", legacy.CallerConversationIDs(), legacy.CallerPosterID())
		}
		if _, err := conn.QueryTexts(0); err == nil {
			t.Error("QueryTexts(0) succeeded")
		}
	})
}

func TestConnector_QueryTextsComeFromTheCallersConversations(t *testing.T) {
	t.Parallel()
	pl := plan(t, smallConnector)
	const n = 6
	texts, err := pl.QueryTexts(n)
	if err != nil {
		t.Fatalf("QueryTexts(%d): %v", n, err)
	}
	again, err := pl.QueryTexts(n)
	if err != nil || !slices.Equal(texts, again) {
		t.Fatalf("QueryTexts is not deterministic: %v then %v (%v)", texts, again, err)
	}
	if len(texts) != n || len(slices.Compact(slices.Sorted(slices.Values(texts)))) != n {
		t.Fatalf("QueryTexts(%d) = %v; want %d distinct texts", n, texts, n)
	}
	member := pl.CallerConversationIDs()
	var callerText []string
	for _, m := range connectorMessages(t, pl) {
		if slices.Contains(member, m.Message.ConversationID) {
			callerText = append(callerText, " "+m.Message.Text+" ")
		}
	}
	for _, q := range texts {
		if w := len(strings.Fields(q)); w < 1 || w > 2 {
			t.Fatalf("query text %q has %d words; want 1 or 2", q, w)
		}
		if !slices.ContainsFunc(callerText, func(s string) bool { return strings.Contains(s, " "+q+" ") }) {
			t.Fatalf("query text %q is in no message of the caller's conversations %v", q, member)
		}
	}
}

func TestSyntheticVector_DeterministicUnitVectors(t *testing.T) {
	t.Parallel()
	v := backlog.SyntheticVector(7, "item", "vector-key-1")
	if len(v) != store.EmbeddingDim {
		t.Fatalf("length %d; want the store's %d", len(v), store.EmbeddingDim)
	}
	var norm float64
	for _, x := range v {
		norm += float64(x) * float64(x)
	}
	if math.Abs(norm-1) > 1e-4 {
		t.Fatalf("squared norm %f; want a unit vector", norm)
	}
	if !slices.Equal(v, backlog.SyntheticVector(7, "item", "vector-key-1")) {
		t.Fatal("the same seed, kind and key gave different vectors")
	}
	for _, other := range [][]float32{
		backlog.SyntheticVector(8, "item", "vector-key-1"),
		backlog.SyntheticVector(7, "chunk", "vector-key-1"),
		backlog.SyntheticVector(7, "item", "vector-key-2"),
	} {
		if slices.Equal(v, other) {
			t.Fatal("a different seed, kind or key gave the same vector")
		}
	}
}

// TestConnectorWrite_QueryReadyAndCallerAccepted writes a small
// connector corpus and checks it the way the SR-20 measurement relies
// on it: nothing pending, every snapshot complete and successful at
// ObservedAt, and the caller accepted by the caller gate of the
// deployment resolved from the written config, seeing exactly its
// conversations' messages through a restricted browse chain.
func TestConnectorWrite_QueryReadyAndCallerAccepted(t *testing.T) {
	testkit.PinProductionPaths(t)
	ctx := context.Background()
	pl := plan(t, smallConnector)
	want := digest(t, pl)
	observedAt := time.Date(2026, time.April, 1, 12, 0, 0, 0, time.UTC)

	target := filepath.Join(t.TempDir(), "visibility-corpus")
	got, err := pl.Write(ctx, target, backlog.WriteOptions{EmbeddingModelID: testModelID, ObservedAt: observedAt.Add(400 * time.Millisecond)})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got.Digest != want.Digest || got.MembershipDigest != want.MembershipDigest || got.Messages != want.Messages ||
		got.Conversations != want.Conversations || got.CallerPosterID != want.CallerPosterID ||
		got.CallerConversations != want.CallerConversations || got.Posters != want.Posters || got.Instance != want.Instance {
		t.Fatalf("Write summary %+v; want the plan's %+v", got, want)
	}
	if got.PendingEmbed != 0 || got.PendingChunk != 0 || got.PendingSummary != 0 || got.Chunks == 0 {
		t.Fatalf("pending embed %d, chunk %d, summary %d, chunks %d; want nothing pending and some chunks",
			got.PendingEmbed, got.PendingChunk, got.PendingSummary, got.Chunks)
	}
	if !got.ObservedAt.Equal(observedAt) || got.StateDir != target {
		t.Fatalf("ObservedAt %s, StateDir %q; want %s (whole seconds) and %q", got.ObservedAt, got.StateDir, observedAt, target)
	}
	if body, err := os.ReadFile(config.VisibilityConfigPath(target)); err != nil || len(body) != 0 {
		t.Fatalf("visibility.yaml = %q, %v; want an empty file (every default)", body, err)
	}

	s, err := store.Open(target)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	if n, err := s.CountItems(ctx, store.ListFilter{}); err != nil || n != int64(want.Messages) {
		t.Fatalf("items = %d, %v; want %d", n, err, want.Messages)
	}
	for _, c := range pl.Conversations {
		ref, err := ident.ConversationRef(placeholderInstance, c.ID)
		if err != nil {
			t.Fatalf("ConversationRef(%s): %v", c.ID, err)
		}
		snap, err := s.GetMembershipSnapshot(ctx, ref)
		if err != nil || !snap.Complete || !snap.LastAttemptOK || !snap.LastSuccessfulAt.Equal(observedAt) {
			t.Fatalf("snapshot of %s = %+v, %v; want complete and successful at %s", ref, snap, err, observedAt)
		}
	}

	cfg, err := core.LoadDeploymentConfig(ctx, target)
	if err != nil {
		t.Fatalf("LoadDeploymentConfig: %v", err)
	}
	d, err := core.ResolveDeployment(ctx, s, cfg)
	if err != nil {
		t.Fatalf("ResolveDeployment: %v", err)
	}
	if d.Kind != core.DeploymentConnector || d.EnforcementDisabled() || d.VisibilityConfigMissing {
		t.Fatalf("deployment kind %s, mode %s; want an enforced connector deployment", d.Kind, d.Mode())
	}
	d.Clock = testkit.NewTestClock(observedAt.Add(time.Minute))
	caller := core.DeclareCaller(got.CallerPosterID)
	vis, err := d.CallerVisibilityStateDir(ctx, target, caller)
	if err != nil || !vis.IsRestricted() {
		t.Fatalf("caller gate = restricted %t, %v; want the caller accepted with a restricted decision", vis.IsRestricted(), err)
	}

	member := pl.CallerConversationIDs()
	wantCount := 0
	for _, c := range pl.Conversations {
		if slices.Contains(member, c.ID) {
			wantCount += c.Messages
		}
	}
	req := core.PageRequest{Mode: coretype.RetrievalModeBrowse, K: 5, KHasValue: true, MaxTotal: 10 * want.Messages, Caller: caller}
	seen := map[string]bool{}
	delivered := 0
	for pages := 0; ; pages++ {
		if pages > want.Messages {
			t.Fatal("the browse chain did not end")
		}
		p, err := core.QueryPage(ctx, s, req, core.GatedVisibility(d), core.WithQueryLogging(false))
		if err != nil {
			t.Fatalf("browse page %d: %v", pages+1, err)
		}
		if p.TotalMatching == nil || *p.TotalMatching != int64(wantCount) {
			t.Fatalf("browse page %d total_matching %v; want %d", pages+1, p.TotalMatching, wantCount)
		}
		for _, e := range p.Results {
			if e.Source != placeholderInstance || !slices.Contains(member, e.Scope) {
				t.Fatalf("the caller saw an item of (%s, %s), outside its conversations %v", e.Source, e.Scope, member)
			}
			seen[e.Scope] = true
		}
		delivered += len(p.Results)
		if !p.HasMore {
			break
		}
		req = core.PageRequest{Cursor: *p.NextCursor, Caller: caller}
	}
	if delivered != wantCount || len(seen) != len(member) {
		t.Fatalf("the caller saw %d items in %d conversations; want %d in %d", delivered, len(seen), wantCount, len(member))
	}
}

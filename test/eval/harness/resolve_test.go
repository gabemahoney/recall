package harness

// Executor.Args-level tests for the roster-resolution seam extended in
// t2.ou8.25.de: ResolveChannel / ResolveAuthor now accept a manifest
// entry's ID (verbatim pass-through) in addition to its Key or Name.
// These are hermetic — no recall binary, no state build, no network —
// so they exercise ONLY the Args rendering and the resolver closures.
// All positive-case IDs and names come from the SAME loaded Manifest
// entry so the two cannot drift; no Slack IDs/names/ts literals appear
// in this file.

import (
	"strings"
	"testing"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// newResolveExecutor wires an Executor exactly like production
// (cmd/eval/main.go): resolver closures over the loaded Manifest.
// StateDir/BinPath/ConceptsPath are arbitrary — Args does not touch
// disk or spawn a process.
func newResolveExecutor(t *testing.T) (*Executor, *corpusfmt.Manifest) {
	t.Helper()
	m, err := corpusfmt.LoadManifest("../corpus/manifest.yaml")
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	e := &Executor{
		BinPath:      "recall",
		StateDir:     "/dev/null/state",
		ConceptsPath: "/dev/null/concepts.json",
		ResolveChannel: func(name string) (string, bool) {
			c, ok := m.ChannelByKey(name)
			return c.ID, ok
		},
		ResolveAuthor: func(name string) (string, bool) {
			u, ok := m.UserByKey(name)
			return u.ID, ok
		},
	}
	return e, m
}

// pickChannel returns the first "channel"-kind manifest entry (DMs are
// not offered to the planner, so this mirrors the production surface).
func pickChannel(t *testing.T, m *corpusfmt.Manifest) corpusfmt.Channel {
	t.Helper()
	for _, c := range m.Channels {
		if c.Kind == "channel" {
			return c
		}
	}
	t.Fatal("manifest has no channel-kind entries")
	return corpusfmt.Channel{}
}

// pickUser returns the first non-bot manifest user.
func pickUser(t *testing.T, m *corpusfmt.Manifest) corpusfmt.User {
	t.Helper()
	for _, u := range m.Users {
		if !u.Bot {
			return u
		}
	}
	t.Fatal("manifest has no non-bot users")
	return corpusfmt.User{}
}

// flagValue returns the token immediately following `flag` in argv, or
// "" if the flag is absent.
func flagValue(argv []string, flag string) string {
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == flag {
			return argv[i+1]
		}
	}
	return ""
}

// TestResolvChannelIDPassThrough — a Plan whose Channel is a loaded
// entry's ID renders `--scope <that same ID>`.
func TestResolvChannelIDPassThrough(t *testing.T) {
	e, m := newResolveExecutor(t)
	c := pickChannel(t, m)

	argv, err := e.Args(Plan{Mode: "browse", Channel: c.ID})
	if err != nil {
		t.Fatalf("Args: %v", err)
	}
	if got := flagValue(argv, "--scope"); got != c.ID {
		t.Fatalf("--scope for channel ID %q: got %q want %q (argv=%v)", c.ID, got, c.ID, argv)
	}
}

// TestResolvAuthorIDPassThrough — a Plan whose Author is a loaded
// entry's ID renders `--author <that same ID>`.
func TestResolvAuthorIDPassThrough(t *testing.T) {
	e, m := newResolveExecutor(t)
	u := pickUser(t, m)

	argv, err := e.Args(Plan{Mode: "browse", Author: u.ID})
	if err != nil {
		t.Fatalf("Args: %v", err)
	}
	if got := flagValue(argv, "--author"); got != u.ID {
		t.Fatalf("--author for user ID %q: got %q want %q (argv=%v)", u.ID, got, u.ID, argv)
	}
}

// TestResolvChannelNameAndKeyResolveToSameID — the SAME manifest
// channel entry's Name (and Key) both resolve to that entry's ID.
func TestResolvChannelNameAndKeyResolveToSameID(t *testing.T) {
	e, m := newResolveExecutor(t)
	c := pickChannel(t, m)

	// Name path.
	argv, err := e.Args(Plan{Mode: "browse", Channel: c.Name})
	if err != nil {
		t.Fatalf("Args(name): %v", err)
	}
	if got := flagValue(argv, "--scope"); got != c.ID {
		t.Fatalf("--scope for channel Name %q: got %q want %q", c.Name, got, c.ID)
	}
	// `#` prefix trimming — planner may emit either form.
	argv, err = e.Args(Plan{Mode: "browse", Channel: "#" + c.Name})
	if err != nil {
		t.Fatalf("Args(#name): %v", err)
	}
	if got := flagValue(argv, "--scope"); got != c.ID {
		t.Fatalf("--scope for channel #Name: got %q want %q", got, c.ID)
	}

	// Key path (Key is a manifest-internal symbol; always present per
	// LoadManifest validation).
	if c.Key != "" {
		argv, err = e.Args(Plan{Mode: "browse", Channel: c.Key})
		if err != nil {
			t.Fatalf("Args(key): %v", err)
		}
		if got := flagValue(argv, "--scope"); got != c.ID {
			t.Fatalf("--scope for channel Key %q: got %q want %q", c.Key, got, c.ID)
		}
	}
}

// TestResolvUserNameAndKeyResolveToSameID — the SAME manifest user
// entry's Name (and Key) both resolve to that entry's ID.
func TestResolvUserNameAndKeyResolveToSameID(t *testing.T) {
	e, m := newResolveExecutor(t)
	u := pickUser(t, m)

	argv, err := e.Args(Plan{Mode: "browse", Author: u.Name})
	if err != nil {
		t.Fatalf("Args(name): %v", err)
	}
	if got := flagValue(argv, "--author"); got != u.ID {
		t.Fatalf("--author for user Name %q: got %q want %q", u.Name, got, u.ID)
	}
	// `@` prefix trimming.
	argv, err = e.Args(Plan{Mode: "browse", Author: "@" + u.Name})
	if err != nil {
		t.Fatalf("Args(@name): %v", err)
	}
	if got := flagValue(argv, "--author"); got != u.ID {
		t.Fatalf("--author for user @Name: got %q want %q", got, u.ID)
	}

	if u.Key != "" {
		argv, err = e.Args(Plan{Mode: "browse", Author: u.Key})
		if err != nil {
			t.Fatalf("Args(key): %v", err)
		}
		if got := flagValue(argv, "--author"); got != u.ID {
			t.Fatalf("--author for user Key %q: got %q want %q", u.Key, got, u.ID)
		}
	}
}

// resolveSentinel is a value that plainly matches no manifest Key,
// Name, or ID (all-lowercase ASCII with slashes; Slack IDs are
// uppercase alphanumeric, keys/names are single lowercase tokens).
const resolveSentinel = "no/such/roster/entry"

// TestResolvUnknownChannelErrors — neither-matches sentinel is
// rejected by Executor.Args with the documented error.
func TestResolvUnknownChannelErrors(t *testing.T) {
	e, m := newResolveExecutor(t)
	// Guard: the sentinel really doesn't collide with anything loaded.
	if _, ok := m.ChannelByKey(resolveSentinel); ok {
		t.Fatalf("sentinel %q unexpectedly matched a channel", resolveSentinel)
	}

	_, err := e.Args(Plan{Mode: "browse", Channel: resolveSentinel})
	if err == nil {
		t.Fatal("expected error for unknown channel, got nil")
	}
	if !strings.Contains(err.Error(), "unknown channel") {
		t.Fatalf("error %q does not mention \"unknown channel\"", err)
	}
}

// TestResolvUnknownAuthorErrors — same, for --author.
func TestResolvUnknownAuthorErrors(t *testing.T) {
	e, m := newResolveExecutor(t)
	if _, ok := m.UserByKey(resolveSentinel); ok {
		t.Fatalf("sentinel %q unexpectedly matched a user", resolveSentinel)
	}

	_, err := e.Args(Plan{Mode: "browse", Author: resolveSentinel})
	if err == nil {
		t.Fatal("expected error for unknown author, got nil")
	}
	if !strings.Contains(err.Error(), "unknown author") {
		t.Fatalf("error %q does not mention \"unknown author\"", err)
	}
}

// TestResolvNonBrowseEmptyTextErrors — SR-5.3: a non-browse mode with
// no text is rejected by Executor.Args before any resolution happens.
func TestResolvNonBrowseEmptyTextErrors(t *testing.T) {
	e, _ := newResolveExecutor(t)

	for _, mode := range []string{"lexical", "semantic", "hybrid"} {
		_, err := e.Args(Plan{Mode: mode, Text: ""})
		if err == nil {
			t.Fatalf("mode=%q text=\"\": expected error, got nil", mode)
		}
		if !strings.Contains(err.Error(), mode) {
			t.Fatalf("mode=%q: error %q does not mention the mode", mode, err)
		}
	}
}

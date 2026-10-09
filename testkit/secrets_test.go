package testkit

// Tests: the run-time test-secret plumbing in secrets.go (SR-18.2,
// SR-18.3): a TestSecret never renders its value; each generator yields
// the shape it names; WriteSecretsFile writes each variant at the
// default or override location with the matching pins, inside test-owned
// directories its owner removes; token entries (SecretsFixture.Tokens)
// load back under their keys without moving a variant's bad line, and
// RotateToken rewrites or adds one in place at the file's mode;
// StartServe's secrets guard refuses a file inside the state directory
// and a conflicting pin in ServeOptions.Env; AssertNoSecrets reports
// only a location and a count, and never counts an empty or
// whitespace-only value.
//
// Not here: how recall classifies these values and loads these files
// (internal/config), and serve, CLI and status reading them
// (cmd/recall, test/acceptance). sanitisedServeEnv's own pins are in
// serve_env_test.go. The token generators are in slack_tokens_test.go.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
)

// urlSafeAlphabet and stdAlphabet are base64's two alphabets.
const (
	urlSafeAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	stdAlphabet     = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
)

// onlyFrom reports whether every byte of s is in alphabet.
func onlyFrom(s, alphabet string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return !strings.ContainsRune(alphabet, r) })
}

func TestTestSecret_NeverRendersValue(t *testing.T) {
	s := NewAdminSecret(t)
	type holder struct {
		Exported   TestSecret
		unexported TestSecret
	}
	h := holder{Exported: s, unexported: s}
	js, err := json.Marshal(h)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	text, err := s.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText: %v", err)
	}
	renderings := map[string]string{
		"String":         s.String(),
		"GoString":       s.GoString(),
		"MarshalText":    string(text),
		"JSON of holder": string(js),
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%10.3s"} {
		renderings[verb+" of secret"] = fmt.Sprintf(verb, s)
		renderings[verb+" of holder"] = fmt.Sprintf(verb, h)
	}
	for name, out := range renderings {
		if n := CountSecretMatches([]byte(out), s); n != 0 {
			t.Errorf("%s shows the value: %d match(es)", name, n)
		}
	}
	for _, name := range []string{"String", "GoString", "MarshalText", "%v of secret", "%x of secret"} {
		if renderings[name] != TestSecretMarker {
			t.Errorf("%s = %q, want the marker %q", name, renderings[name], TestSecretMarker)
		}
	}
	if s.Reveal() == "" || (TestSecret{}).Reveal() != "" || !(TestSecret{}).IsZero() || s.IsZero() {
		t.Errorf("Reveal/IsZero: a generated secret must reveal a value and the zero one nothing")
	}
}

func TestSecretGenerators_Shapes(t *testing.T) {
	admin := NewAdminSecret(t)
	if again := NewAdminSecret(t); again.Reveal() == admin.Reveal() {
		t.Fatalf("two NewAdminSecret calls returned the same value")
	}
	strong := func(v string) bool {
		return len(v) == config.AdminSecretMinLength && onlyFrom(v, urlSafeAlphabet)
	}
	if !strong(admin.Reveal()) {
		t.Errorf("NewAdminSecret: want %d URL-safe base64 characters", config.AdminSecretMinLength)
	}
	wrong := NewWrongSecret(t, admin)
	if !strong(wrong.Reveal()) || wrong.Reveal() == admin.Reveal() {
		t.Errorf("NewWrongSecret: want a strong value different from the admin secret")
	}

	minLen := config.AdminSecretMinLength
	shapes := map[WeakSecretKind]func(v string) bool{
		WeakSecretShort: func(v string) bool { return len(v) == minLen-1 && onlyFrom(v, urlSafeAlphabet) },
		WeakSecretStdPlus: func(v string) bool {
			return len(v) == minLen && onlyFrom(v, stdAlphabet) && strings.Contains(v, "+") && !strings.Contains(v, "/")
		},
		WeakSecretStdSlash: func(v string) bool {
			return len(v) == minLen && onlyFrom(v, stdAlphabet) && strings.Contains(v, "/") && !strings.Contains(v, "+")
		},
		WeakSecretPadded: func(v string) bool {
			body, ok := strings.CutSuffix(v, "=")
			return ok && len(body) == minLen && onlyFrom(body, urlSafeAlphabet)
		},
		WeakSecretPosterID: func(v string) bool {
			_, err := ident.ParsePosterID(v)
			return err == nil && len(v) > minLen
		},
		WeakSecretOtherChar: func(v string) bool {
			return len(v) == minLen && strings.Count(v, string(weakSecretOtherChar)) == 1 &&
				onlyFrom(strings.Replace(v, string(weakSecretOtherChar), "A", 1), urlSafeAlphabet)
		},
	}
	if len(shapes) != len(WeakSecretKinds) {
		t.Fatalf("shape table covers %d kinds, WeakSecretKinds lists %d", len(shapes), len(WeakSecretKinds))
	}
	for _, kind := range WeakSecretKinds {
		t.Run(kind.String(), func(t *testing.T) {
			// Repeated: the forced character lands at a random position.
			for i := 0; i < 20; i++ {
				if !shapes[kind](NewWeakSecret(t, kind).Reveal()) {
					t.Fatalf("NewWeakSecret(%s) produced a value of the wrong shape", kind)
				}
			}
		})
	}
}

func TestSecretDerivations_Shapes(t *testing.T) {
	for _, n := range []int{1, 2, 3, 4, 20, config.AdminSecretMinLength - 1, config.AdminSecretMinLength, 44, 86} {
		a, b := NewAdminSecretOfLength(t, n), NewAdminSecretOfLength(t, n)
		if len(a.Reveal()) != n || !onlyFrom(a.Reveal(), urlSafeAlphabet) {
			t.Errorf("NewAdminSecretOfLength(%d): want %d URL-safe base64 characters, got %d", n, n, len(a.Reveal()))
		}
		if n >= 20 && a.Reveal() == b.Reveal() {
			t.Errorf("NewAdminSecretOfLength(%d): two calls returned the same value", n)
		}
	}

	base := NewAdminSecret(t)
	orig := base.Reveal()
	for _, tc := range []struct {
		i        int
		fragment string
	}{{0, "-"}, {config.AdminSecretMinLength - 1, "_"}, {21, " "}, {config.AdminSecretMinLength - 1, "é"}} {
		got := SecretWithAt(t, base, tc.i, tc.fragment).Reveal()
		want := orig[:tc.i] + tc.fragment + orig[tc.i+1:]
		if got != want {
			t.Errorf("SecretWithAt(%d, %q): value is not the base with that byte replaced", tc.i, tc.fragment)
		}
		if base.Reveal() != orig {
			t.Fatalf("SecretWithAt(%d, %q) changed the base secret", tc.i, tc.fragment)
		}
	}
	if fmt.Sprint(SecretWithAt(t, base, 0, "-")) != TestSecretMarker {
		t.Errorf("SecretWithAt result renders something other than %q", TestSecretMarker)
	}
}

func TestWriteSecretsFile_VariantsAndLocations(t *testing.T) {
	variants := []SecretsVariant{
		SecretsValid, SecretsAbsent, SecretsNoAdminKey, SecretsEmptyAdmin,
		SecretsGroupBits, SecretsOtherBits, SecretsDirectory, SecretsSymlink,
		SecretsParseFailure, SecretsDuplicateKey,
	}
	if len(variants) != len(secretsVariantNames) {
		t.Fatalf("test covers %d variants, secrets.go names %d", len(variants), len(secretsVariantNames))
	}
	for _, atOverride := range []bool{false, true} {
		for _, v := range variants {
			var written *WrittenSecrets
			t.Run(fmt.Sprintf("%s/override=%v", v, atOverride), func(t *testing.T) {
				written = WriteSecretsFile(t, SecretsFixture{Variant: v, AtOverride: atOverride})
				w := written

				wantOverride := ""
				if atOverride {
					wantOverride = w.Path
					if filepath.Base(w.Path) != SecretsOverrideFileName || strings.HasPrefix(w.Path, w.ConfigHome+string(filepath.Separator)) {
						t.Errorf("override path %q: want %s outside the config home", w.Path, SecretsOverrideFileName)
					}
				} else if w.Path != config.SecretsFilePathIn(w.ConfigHome) {
					t.Errorf("default path %q, want %q", w.Path, config.SecretsFilePathIn(w.ConfigHome))
				}
				if got := pinnedChildValue(t, w.Env, config.ConfigHomeEnvVar); got != w.ConfigHome {
					t.Errorf("Env %s = %q, want the config home %q", config.ConfigHomeEnvVar, got, w.ConfigHome)
				}
				if got := pinnedChildValue(t, w.Env, config.SecretsFileEnvVar); got != wantOverride {
					t.Errorf("Env %s = %q, want %q", config.SecretsFileEnvVar, got, wantOverride)
				}
				if w.AdminSecret.IsZero() {
					t.Errorf("AdminSecret is zero; the writer must generate one")
				}
				wantBadLine := 0
				if v == SecretsParseFailure || v == SecretsDuplicateKey {
					wantBadLine = SecretsBadLine
				}
				if w.BadLine != wantBadLine {
					t.Errorf("BadLine = %d, want %d", w.BadLine, wantBadLine)
				}

				info, err := os.Lstat(w.Path)
				switch v {
				case SecretsAbsent:
					if !os.IsNotExist(err) {
						t.Fatalf("absent variant: Lstat err = %v, want not-exist", err)
					}
					return
				case SecretsDirectory:
					if err != nil || !info.IsDir() {
						t.Fatalf("directory variant: want a directory at the path (err %v)", err)
					}
					return
				case SecretsSymlink:
					if err != nil || info.Mode()&os.ModeSymlink == 0 {
						t.Fatalf("symlink variant: want a symlink at the path (err %v)", err)
					}
					if info, err = os.Stat(w.Path); err != nil || !info.Mode().IsRegular() {
						t.Fatalf("symlink variant: want a regular target (err %v)", err)
					}
				}
				if err != nil {
					t.Fatalf("Lstat: %v", err)
				}
				wantMode := SecretsFileMode
				switch v {
				case SecretsGroupBits:
					wantMode = SecretsGroupBitsMode
				case SecretsOtherBits:
					wantMode = SecretsOtherBitsMode
				}
				if got := info.Mode().Perm(); got != wantMode {
					t.Errorf("mode = %v, want %v", got, wantMode)
				}
			})
			if written != nil {
				for _, p := range []string{written.Path, written.ConfigHome} {
					if _, err := os.Lstat(p); !os.IsNotExist(err) {
						t.Errorf("%s/override=%v: %q survived its test (err %v); the owner must remove it", v, atOverride, p, err)
					}
				}
			}
		}
	}

	t.Run("given config home and admin secret are used", func(t *testing.T) {
		home := t.TempDir()
		weak := NewWeakSecret(t, WeakSecretShort)
		w := WriteSecretsFile(t, SecretsFixture{ConfigHome: home, AdminSecret: weak})
		if w.ConfigHome != home || w.AdminSecret.Reveal() != weak.Reveal() {
			t.Fatalf("WriteSecretsFile ignored the fixture's config home or admin secret")
		}
		data, err := os.ReadFile(w.Path)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if n := CountSecretMatches(data, weak); n != 1 {
			t.Fatalf("file holds the given admin secret %d time(s), want 1", n)
		}
	})
}

func TestStartServeSecrets_Guards(t *testing.T) {
	stateDir := t.TempDir()
	cases := []struct {
		name    string
		opts    ServeOptions
		wantErr string
	}{
		{
			name: "no fixture writes nothing",
			opts: ServeOptions{StateDir: stateDir},
		},
		{
			name: "file outside the state directory",
			opts: ServeOptions{StateDir: stateDir, Secrets: &SecretsFixture{}},
		},
		{
			name:    "config home inside the state directory",
			opts:    ServeOptions{StateDir: stateDir, Secrets: &SecretsFixture{ConfigHome: filepath.Join(stateDir, "config")}},
			wantErr: "inside the state directory",
		},
		{
			name:    "Env sets the config home",
			opts:    ServeOptions{StateDir: stateDir, Env: []string{config.ConfigHomeEnvVar + "=" + t.TempDir()}, Secrets: &SecretsFixture{}},
			wantErr: config.ConfigHomeEnvVar,
		},
		{
			name:    "Env sets the override",
			opts:    ServeOptions{StateDir: stateDir, Env: []string{config.SecretsFileEnvVar + "="}, Secrets: &SecretsFixture{}},
			wantErr: config.SecretsFileEnvVar,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, err := startServeSecrets(t, tc.opts)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want one naming %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("startServeSecrets: %v", err)
			}
			if (w != nil) != (tc.opts.Secrets != nil) {
				t.Fatalf("written = %v, want a file exactly when a fixture is given", w != nil)
			}
		})
	}
}

// recordingTB captures Errorf so AssertNoSecrets' report can be read.
type recordingTB struct {
	testing.TB
	errs []string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}

func TestAssertNoSecrets_ReportsLocationAndCountOnly(t *testing.T) {
	a, b := NewAdminSecret(t), NewWeakSecret(t, WeakSecretShort)
	const location = "serve stderr"
	cases := []struct {
		name      string
		data      string
		wantCount int
	}{
		{name: "clean", data: "nothing secret here", wantCount: 0},
		{name: "one secret twice", data: "x" + a.Reveal() + "y" + a.Reveal(), wantCount: 2},
		{name: "two secrets once each", data: a.Reveal() + "\n" + b.Reveal(), wantCount: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recordingTB{TB: t}
			AssertNoSecrets(rec, location, []byte(tc.data), a, b, TestSecret{})
			if got := CountSecretMatches([]byte(tc.data), a, b, TestSecret{}); got != tc.wantCount {
				t.Fatalf("CountSecretMatches = %d, want %d", got, tc.wantCount)
			}
			if tc.wantCount == 0 {
				if len(rec.errs) != 0 {
					t.Fatalf("clean data reported %d error(s)", len(rec.errs))
				}
				return
			}
			if len(rec.errs) != 1 {
				t.Fatalf("got %d error(s), want 1", len(rec.errs))
			}
			msg := rec.errs[0]
			if !strings.Contains(msg, location) || !strings.Contains(msg, fmt.Sprintf("%d match", tc.wantCount)) {
				t.Errorf("report does not name the location and count %d", tc.wantCount)
			}
			if n := CountSecretMatches([]byte(msg), a, b); n != 0 {
				t.Errorf("report shows a secret value: %d match(es)", n)
			}
		})
	}
}

// loadSecrets loads path with recall's own loader, failing tb on any
// problem.
func loadSecrets(tb testing.TB, path string) *config.SecretsFile {
	tb.Helper()
	f, err := config.LoadSecretsFile(path, config.SecretsLoadOptions{})
	if err != nil || f == nil {
		tb.Fatalf("LoadSecretsFile: file %v, err %v", f != nil, err)
	}
	return f
}

// assertTokenLoads fails tb unless key loads back as want ("" for a
// value the parser reads as empty).
func assertTokenLoads(tb testing.TB, f *config.SecretsFile, key, want string) {
	tb.Helper()
	got, ok := f.Lookup(key)
	if !ok || got.Reveal() != want {
		tb.Errorf("Lookup(%s): found=%v, value matches=%v; want found and matching", key, ok, got.Reveal() == want)
	}
}

// onlyEntry fails tb unless dir holds exactly name (no leftover
// temporary file).
func onlyEntry(tb testing.TB, dir, name string) {
	tb.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		tb.Fatalf("read %s: %v", dir, err)
	}
	if len(entries) != 1 || entries[0].Name() != name {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		tb.Errorf("%s holds %v, want only %s", dir, names, name)
	}
}

// fatalTB records a Fatalf and its message and ends the goroutine, as the
// real Fatalf does, so a helper's refusal can be observed.
type fatalTB struct {
	testing.TB
	fatal bool
	msg   string
}

func (f *fatalTB) Helper() {}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.fatal, f.msg = true, fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func TestWriteSecretsFile_Tokens(t *testing.T) {
	t.Parallel()
	t.Run("tokens load back under their keys beside the admin secret", func(t *testing.T) {
		t.Parallel()
		user, other := NewSlackUserToken(t), NewSlackUserToken(t)
		w := WriteSecretsFile(t, SecretsFixture{Tokens: []SecretsToken{{SecretsTokenKey, user}, {SecretsTokenKeyOther, other}}})
		f := loadSecrets(t, w.Path)
		assertTokenLoads(t, f, SecretsTokenKey, user.Reveal())
		assertTokenLoads(t, f, SecretsTokenKeyOther, other.Reveal())
		assertTokenLoads(t, f, config.AdminSecretKey, w.AdminSecret.Reveal())
		if w.Token(t, SecretsTokenKey).Reveal() != user.Reveal() || w.Token(t, SecretsTokenKeyOther).Reveal() != other.Reveal() || len(w.Tokens) != 2 {
			t.Errorf("WrittenSecrets.Tokens does not record the two tokens written")
		}
		info, err := os.Stat(w.Path)
		if err != nil || info.Mode().Perm() != SecretsFileMode {
			t.Errorf("mode: %v (err %v), want %v", info.Mode().Perm(), err, SecretsFileMode)
		}
	})
	t.Run("no tokens is the missing token key", func(t *testing.T) {
		t.Parallel()
		w := WriteSecretsFile(t, SecretsFixture{})
		if _, ok := loadSecrets(t, w.Path).Lookup(SecretsTokenKey); ok || len(w.Tokens) != 0 {
			t.Errorf("a file written without Tokens has a token key")
		}
	})
	t.Run("a whitespace-only token reads back empty", func(t *testing.T) {
		t.Parallel()
		w := WriteSecretsFile(t, SecretsFixture{Tokens: []SecretsToken{{SecretsTokenKey, NewSlackWrongShapeToken(t, SlackTokenWhitespace)}}})
		assertTokenLoads(t, loadSecrets(t, w.Path), SecretsTokenKey, "")
	})
	for _, v := range []SecretsVariant{SecretsParseFailure, SecretsDuplicateKey} {
		t.Run(v.String()+" keeps its bad line", func(t *testing.T) {
			t.Parallel()
			w := WriteSecretsFile(t, SecretsFixture{Variant: v, Tokens: []SecretsToken{{SecretsTokenKey, NewSlackUserToken(t)}}})
			_, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{})
			var fe *config.SecretsFileError
			if !errors.As(err, &fe) || fe.Line != SecretsBadLine || w.BadLine != SecretsBadLine {
				t.Errorf("load err %v, BadLine %d; want a failure at line %d", err, w.BadLine, SecretsBadLine)
			}
		})
	}
	for _, v := range []SecretsVariant{SecretsAbsent, SecretsDirectory} {
		t.Run(v.String()+" writes no file and records no tokens", func(t *testing.T) {
			t.Parallel()
			w := WriteSecretsFile(t, SecretsFixture{Variant: v, Tokens: []SecretsToken{{SecretsTokenKey, NewSlackUserToken(t)}}})
			if w.Tokens != nil {
				t.Errorf("WrittenSecrets.Tokens = %d entr(ies), want nil: no file holds them", len(w.Tokens))
			}
			// RotateToken has no file to rewrite, so it fails the test.
			rec := &fatalTB{TB: t}
			done := make(chan struct{})
			go func() {
				defer close(done)
				w.RotateToken(rec, SecretsTokenKey, NewSlackUserToken(t))
			}()
			<-done
			if !rec.fatal {
				t.Errorf("RotateToken on %s did not fail the test", v)
			}
		})
	}
	t.Run("symlink variant writes tokens to the target", func(t *testing.T) {
		t.Parallel()
		tok := NewSlackUserToken(t)
		w := WriteSecretsFile(t, SecretsFixture{Variant: SecretsSymlink, Tokens: []SecretsToken{{SecretsTokenKey, tok}}})
		data, err := os.ReadFile(w.Path)
		if err != nil || CountSecretMatches(data, tok) != 1 {
			t.Errorf("the link's target holds the token %d time(s) (err %v), want 1", CountSecretMatches(data, tok), err)
		}
	})
	t.Run("invalid token keys are refused", func(t *testing.T) {
		t.Parallel()
		tok := NewSlackUserToken(t)
		for _, tc := range []struct {
			name   string
			tokens []SecretsToken
		}{
			{"the admin key", []SecretsToken{{config.AdminSecretKey, tok}}},
			{"a key outside the grammar", []SecretsToken{{"0" + SecretsTokenKey, tok}}},
			{"an empty key", []SecretsToken{{"", tok}}},
			{"a key given twice", []SecretsToken{{SecretsTokenKey, tok}, {SecretsTokenKey, NewSlackUserToken(t)}}},
		} {
			if _, err := writeSecretsFile(t, SecretsFixture{Tokens: tc.tokens}); err == nil {
				t.Errorf("%s: written, want refused", tc.name)
			} else if CountSecretMatches([]byte(err.Error()), tok) != 0 {
				t.Errorf("%s: the error shows the token", tc.name)
			}
		}
	})
}

func TestWrittenSecrets_RotateToken(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		variant  SecretsVariant
		initial  bool        // write SecretsTokenKey before rotating
		chmod    os.FileMode // when set, chmod Path to it before rotating
		wantMode os.FileMode
	}{
		{name: "replaces an existing token", variant: SecretsValid, initial: true, wantMode: SecretsFileMode},
		{name: "adds a missing token key", variant: SecretsValid, wantMode: SecretsFileMode},
		{name: "keeps a permission variant's mode", variant: SecretsGroupBits, initial: true, wantMode: SecretsGroupBitsMode},
		{name: "rewrites a symlink's target", variant: SecretsSymlink, initial: true, wantMode: SecretsFileMode},
		// chmod is applied through Path after the write, as a test
		// making the file "rejected" does; for a symlink it reaches the
		// target.
		{name: "keeps a mode set after the write", variant: SecretsValid, initial: true, chmod: SecretsOtherBitsMode, wantMode: SecretsOtherBitsMode},
		{name: "keeps a symlink target's mode set after the write", variant: SecretsSymlink, initial: true, chmod: SecretsGroupBitsMode, wantMode: SecretsGroupBitsMode},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			old, next := NewSlackUserToken(t), NewSlackUserToken(t)
			fx := SecretsFixture{Variant: tc.variant}
			if tc.initial {
				fx.Tokens = []SecretsToken{{SecretsTokenKey, old}}
			}
			w := WriteSecretsFile(t, fx)
			if tc.chmod != 0 {
				if err := os.Chmod(w.Path, tc.chmod); err != nil {
					t.Fatalf("chmod: %v", err)
				}
			}
			w.RotateToken(t, SecretsTokenKey, next)

			if w.Token(t, SecretsTokenKey).Reveal() != next.Reveal() {
				t.Errorf("WrittenSecrets.Token does not return the rotated value")
			}
			data, err := os.ReadFile(w.Path)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if CountSecretMatches(data, next) != 1 || CountSecretMatches(data, old) != 0 || CountSecretMatches(data, w.AdminSecret) != 1 {
				t.Errorf("after rotation the file holds new %d, old %d, admin %d time(s); want 1, 0, 1",
					CountSecretMatches(data, next), CountSecretMatches(data, old), CountSecretMatches(data, w.AdminSecret))
			}
			info, err := os.Stat(w.Path)
			if err != nil || info.Mode().Perm() != tc.wantMode {
				t.Errorf("mode after rotation %v (err %v), want %v", info.Mode().Perm(), err, tc.wantMode)
			}
			target := w.Path
			if tc.variant == SecretsSymlink {
				if li, err := os.Lstat(w.Path); err != nil || li.Mode()&os.ModeSymlink == 0 {
					t.Fatalf("the path is no longer a symlink (err %v)", err)
				}
				if target, err = filepath.EvalSymlinks(w.Path); err != nil {
					t.Fatalf("resolve link: %v", err)
				}
			}
			onlyEntry(t, filepath.Dir(target), filepath.Base(target))
			if tc.variant == SecretsValid && tc.chmod == 0 { // a widened mode is not loadable
				f := loadSecrets(t, w.Path)
				assertTokenLoads(t, f, SecretsTokenKey, next.Reveal())
				assertTokenLoads(t, f, config.AdminSecretKey, w.AdminSecret.Reveal())
			}
		})
	}
	t.Run("a parse variant keeps its bad line", func(t *testing.T) {
		t.Parallel()
		w := WriteSecretsFile(t, SecretsFixture{Variant: SecretsParseFailure})
		w.RotateToken(t, SecretsTokenKeyOther, NewSlackUserToken(t))
		_, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{})
		var fe *config.SecretsFileError
		if !errors.As(err, &fe) || fe.Line != SecretsBadLine {
			t.Errorf("load err %v, want a failure at line %d", err, SecretsBadLine)
		}
	})
}

func TestCountSecretMatches_SkipsBlankValues(t *testing.T) {
	t.Parallel()
	empty := NewSlackWrongShapeToken(t, SlackTokenEmpty)
	blank := NewSlackWrongShapeToken(t, SlackTokenWhitespace)
	user := NewSlackUserToken(t)
	// The data holds the whitespace value verbatim and is full of the
	// empty string, so only the skip keeps the count at zero.
	data := []byte("ordinary output" + blank.Reveal() + "with spaces\n")
	if n := CountSecretMatches(data, empty, blank); n != 0 {
		t.Errorf("empty and whitespace-only values counted %d time(s), want 0", n)
	}
	if n := CountSecretMatches(append(data, user.Reveal()...), empty, blank, user); n != 1 {
		t.Errorf("count with a real token %d, want 1", n)
	}
	rec := &recordingTB{TB: t}
	AssertNoSecrets(rec, "stdout", data, empty, blank)
	if len(rec.errs) != 0 {
		t.Errorf("AssertNoSecrets reported blank values: %d error(s)", len(rec.errs))
	}
}

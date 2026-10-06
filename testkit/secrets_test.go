package testkit

// Tests: the run-time test-secret plumbing in secrets.go (SR-18.2,
// SR-18.3): a TestSecret never renders its value; each generator yields
// the shape it names; WriteSecretsFile writes each variant at the
// default or override location with the matching pins, inside test-owned
// directories its owner removes; StartServe's secrets guard refuses a
// file inside the state directory and a conflicting pin in
// ServeOptions.Env; AssertNoSecrets reports only a location and a count.
//
// Not here: how recall classifies these values and loads these files
// (internal/config), and serve, CLI and status reading them
// (cmd/recall, test/acceptance). sanitisedServeEnv's own pins are in
// serve_env_test.go.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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

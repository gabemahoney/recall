package testkit

// Run-time test secrets and the test-owned secrets file. Every admin secret a test uses comes from
// here: generated at run time with crypto/rand, never a constant, never
// printed, written only to a test-owned mode-0600 file outside the state
// directory, and never read from a developer's real secrets file.
//
// # Values: TestSecret
//
// A TestSecret holds one generated value behind a pointer. Every
// rendering (every fmt verb and flag, String, GoString, JSON and text
// marshalling) is TestSecretMarker, and a reflective print of a struct
// holding one shows only an address. Reveal is the one way to the raw
// value; call it only to hand the value to the code under test (a
// CallerEnv declaration, a byte comparison), never to log or format it.
// The zero TestSecret holds nothing.
//
// Generators (each value is fresh crypto/rand output; a failure of the
// random source fails the test):
//
//   - NewAdminSecret: a strong admin secret, 32 random bytes in unpadded
//     URL-safe base64 (config.AdminSecretMinLength characters). The
//     strength rule classifies it present.
//   - NewWrongSecret(tb, admin): another strong value that differs from
//     admin, for "a wrong value behaves like an unknown caller". Not
//     secret-bearing; it may go through CallerLiteral.
//   - NewWeakSecret(tb, kind): a value failing the strength rule for
//     exactly the one reason kind names. WeakSecretKinds lists every
//     kind, in a fixed order, for table tests; WeakSecretKind.String is
//     the subtest name. Kinds: WeakSecretShort (42 URL-safe characters),
//     WeakSecretStdPlus and WeakSecretStdSlash (standard-alphabet base64
//     holding '+', respectively '/', and not the other), WeakSecretPadded
//     (padded URL-safe base64 ending in '='), WeakSecretPosterID (a
//     well-formed poster ID, `ContractInstance:U<hex>`, longer than
//     config.AdminSecretMinLength; its ':' is also outside the URL-safe
//     alphabet, so the alphabet and the poster-ID clause both reject
//     it), WeakSecretOtherChar (a strong value with one '.' at a random
//     position).
//   - NewAdminSecretOfLength(tb, n): n fresh URL-safe base64 characters,
//     for lengths on either side of config.AdminSecretMinLength.
//   - SecretWithAt(tb, s, i, fragment): s's value with the byte at index
//     i replaced by fragment ('-', '_', a space, a non-ASCII letter), for
//     a value with a chosen character at a chosen position. The rest is
//     s's random value, so the result is never a constant.
//   - NewJSONEscapingSecret: a fresh value mixing a quote and backslash
//     with HTML-sensitive characters, valid as a Topic key or alias.
//
// # The secrets file: WriteSecretsFile
//
// WriteSecretsFile(tb, SecretsFixture) writes a secrets file and returns
// a *WrittenSecrets: the file's Path, the ConfigHome, the AdminSecret
// written (generated when the fixture left it zero), the BadLine of the
// parse variants, and Env, the pins that point a recall child at it.
// Every file and directory it creates is test-owned (tb.TempDir) and
// removed by tb's cleanup; it never writes under the developer's config
// home or the state directory.
//
// Location (SecretsFixture.AtOverride):
//
//   - false (default location): the file is
//     config.SecretsFilePathIn(ConfigHome), and Env is
//     XDG_CONFIG_HOME=<ConfigHome> plus RECALL_SECRETS_FILE= (empty, so
//     the default location is used);
//   - true (override): the file is SecretsOverrideFileName in its own
//     test-owned directory, and Env is XDG_CONFIG_HOME=<ConfigHome> plus
//     RECALL_SECRETS_FILE=<Path>.
//
// ConfigHome is SecretsFixture.ConfigHome when set (for one config home
// holding both a supervisor config and the secrets file, pass
// SupervisorConfigFixture.ConfigHome), else a fresh tb.TempDir().
//
// Variant (SecretsFixture.Variant, a SecretsVariant). Every file variant
// opens with one comment line, so the admin entry is line 2; contents
// are built from config.AdminSecretKey and SecretsUnusedKey, never from
// inline text:
//
//   - SecretsValid (the zero value): `admin_secret=<AdminSecret>`, 0600;
//   - SecretsAbsent: no file at Path (the directory above exists);
//   - SecretsNoAdminKey: only `SecretsUnusedKey=<random>`, 0600;
//   - SecretsEmptyAdmin: `admin_secret=` with no value, 0600;
//   - SecretsGroupBits / SecretsOtherBits: the valid file at mode
//     SecretsGroupBitsMode / SecretsOtherBitsMode;
//   - SecretsDirectory: a directory at Path;
//   - SecretsSymlink: a symlink at Path to a valid 0600 file in another
//     test-owned directory;
//   - SecretsParseFailure: the valid file plus a line holding only the
//     admin key with no '=', at line SecretsBadLine;
//   - SecretsDuplicateKey: the valid file plus a second admin entry at
//     line SecretsBadLine.
//
// WrittenSecrets.BadLine is SecretsBadLine for the two parse variants and
// 0 otherwise. A test that needs the file to change after it was written
// (chmod 0644 for "rejected") changes Path itself.
//
// Tokens (SecretsFixture.Tokens): every variant that writes a file also
// writes one `<Key>=<Value>` line per SecretsToken, after the admin
// entry and any SecretsBadLine entry, so BadLine is unchanged. Keys are
// testkit constants (SecretsTokenKey, SecretsTokenKeyOther) or any other
// valid secrets-file key except the admin key, each at most once.
// Values are run-time TestSecrets (NewSlackBotToken and the
// wrong-shape generators); a whitespace-only value reads back as empty,
// because the parser trims values. A file with no Tokens is the
// "token key missing" case. WrittenSecrets.Tokens records what was
// written. RotateToken(tb, key, value) rewrites the file with key's line
// set to value (appended when the key was missing), atomically and at
// the file's mode, so a reader re-reading the path sees either the old
// or the new file; for SecretsSymlink it rewrites the link's target.
//
// Using the pins:
//
//   - in-process (cmd/recall): WrittenSecrets.Setenv(t) applies Env with
//     t.Setenv, after isolate();
//   - a recall child: append Env to its environment (last wins over
//     sanitisedServeEnv's pins). NewCLIOnlyHarness(stateDir, w.Env) and
//     SpawnStandaloneCLI(ctx, stateDir, h.Env, ...) both take it;
//   - serve: ServeOptions.Secrets = &SecretsFixture{...}. StartServe
//     writes the file before launch, refuses a file inside the state
//     directory and an opts.Env that sets either pinned variable (use
//     SecretsFixture.ConfigHome instead), appends Env after opts.Env, and
//     records both in ServeHarness.Env, so RunCLI, the status runners,
//     the poster runners and the raw-outcome runners inherit the same
//     file. ServeHarness.Secrets is the *WrittenSecrets.
//
// # Every child is pinned
//
// HermeticRecallEnv (every testkit child, and the acceptance launchers
// built on it), cmd/recall's isolate() and the bridge spawn environment pin
// XDG_CONFIG_HOME to a test-owned directory and RECALL_SECRETS_FILE to
// empty, so with no fixture every child resolves a secrets path inside a
// test-owned, empty config home: absent, never the developer's file.
//
// # Absence: AssertNoSecrets
//
// AssertNoSecrets(tb, location, data, secrets...) fails tb (Errorf, not
// fatal) when data holds the raw value of any non-zero secret given,
// reporting only location and the total match count, never a value or
// the bytes around it. CountSecretMatches is the count alone. Admin
// secrets and tokens are both TestSecrets, so both are accepted; an
// empty or whitespace-only value (a wrong-shape token) is never counted,
// since it would match ordinary output.
//
// Not here: the strength classification and load checks themselves
// (internal/config), and the token-shaped generators (slack_tokens.go).

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// TestSecretMarker is the fixed text every rendering of a TestSecret
// produces.
const TestSecretMarker = "[test secret]"

// adminSecretRandomBytes is the random length of a strong admin secret:
// 32 bytes, config.AdminSecretMinLength characters of unpadded URL-safe
// base64.
const adminSecretRandomBytes = 32

// TestSecret is one run-time generated secret value. Its renderings
// never show the value; see the file comment.
type TestSecret struct {
	// v points at the value; nil is the zero TestSecret. A pointer, so a
	// reflective print of an enclosing struct shows an address.
	v *string
}

// newTestSecret holds value as a TestSecret.
func newTestSecret(value string) TestSecret { return TestSecret{v: &value} }

// IsZero reports whether s holds nothing.
func (s TestSecret) IsZero() bool { return s.v == nil }

// Reveal returns the raw value ("" for the zero TestSecret). Use it only
// to hand the value to the code under test; never log or format it.
func (s TestSecret) Reveal() string {
	if s.v == nil {
		return ""
	}
	return *s.v
}

// String returns TestSecretMarker.
func (s TestSecret) String() string { return TestSecretMarker }

// GoString returns TestSecretMarker.
func (s TestSecret) GoString() string { return TestSecretMarker }

// Format writes TestSecretMarker for every verb and flag.
func (s TestSecret) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, TestSecretMarker) }

// MarshalJSON renders TestSecretMarker as a JSON string.
func (s TestSecret) MarshalJSON() ([]byte, error) { return json.Marshal(TestSecretMarker) }

// MarshalText renders TestSecretMarker.
func (s TestSecret) MarshalText() ([]byte, error) { return []byte(TestSecretMarker), nil }

// randomBytes returns n bytes from crypto/rand, failing tb on error.
func randomBytes(tb testing.TB, n int) []byte {
	tb.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		tb.Fatalf("testkit: crypto/rand: %v", err)
	}
	return b
}

// randomIndex returns a uniform index in [0, n) from crypto/rand.
func randomIndex(tb testing.TB, n int) int {
	tb.Helper()
	i, err := rand.Int(rand.Reader, big.NewInt(int64(n)))
	if err != nil {
		tb.Fatalf("testkit: crypto/rand: %v", err)
	}
	return int(i.Int64())
}

// strongSecretText is 32 random bytes in unpadded URL-safe base64.
func strongSecretText(tb testing.TB) string {
	tb.Helper()
	return base64.RawURLEncoding.EncodeToString(randomBytes(tb, adminSecretRandomBytes))
}

// NewAdminSecret returns a fresh strong admin secret: 32 random bytes,
// unpadded URL-safe base64.
func NewAdminSecret(tb testing.TB) TestSecret {
	tb.Helper()
	return newTestSecret(strongSecretText(tb))
}

// NewWrongSecret returns a fresh strong value that differs from admin.
func NewWrongSecret(tb testing.TB, admin TestSecret) TestSecret {
	tb.Helper()
	for {
		v := strongSecretText(tb)
		if v != admin.Reveal() {
			return newTestSecret(v)
		}
	}
}

// NewAdminSecretOfLength returns n fresh URL-safe base64 characters
// (unpadded); n must be at least 1.
func NewAdminSecretOfLength(tb testing.TB, n int) TestSecret {
	tb.Helper()
	if n < 1 {
		tb.Fatalf("testkit.NewAdminSecretOfLength: length %d, want at least 1", n)
	}
	return newTestSecret(base64.RawURLEncoding.EncodeToString(randomBytes(tb, n*3/4+1))[:n])
}

// NewJSONEscapingSecret returns a fresh secret whose JSON string bodies
// differ from its raw bytes and from each other with HTML escaping on or
// off. It contains no whitespace or control characters, so Topic keys and
// aliases preserve it. It is not a strong admin declaration value.
func NewJSONEscapingSecret(tb testing.TB) TestSecret {
	tb.Helper()
	return SecretWithAt(tb, NewAdminSecret(tb), 8, "\"\\<>&")
}

// SecretWithAt returns a new TestSecret holding s's value with the byte
// at index i replaced by fragment. s must be non-zero and i inside its
// value.
func SecretWithAt(tb testing.TB, s TestSecret, i int, fragment string) TestSecret {
	tb.Helper()
	v := s.Reveal()
	if s.IsZero() || i < 0 || i >= len(v) {
		tb.Fatalf("testkit.SecretWithAt: index %d outside a %d-byte secret", i, len(v))
	}
	return newTestSecret(v[:i] + fragment + v[i+1:])
}

// WeakSecretKind is the one reason a weak admin secret fails the
// strength rule.
type WeakSecretKind int

// Weak admin secret kinds; see the file comment.
const (
	WeakSecretShort WeakSecretKind = iota + 1
	WeakSecretStdPlus
	WeakSecretStdSlash
	WeakSecretPadded
	WeakSecretPosterID
	WeakSecretOtherChar
)

// WeakSecretKinds lists every WeakSecretKind in a fixed order.
var WeakSecretKinds = []WeakSecretKind{
	WeakSecretShort,
	WeakSecretStdPlus,
	WeakSecretStdSlash,
	WeakSecretPadded,
	WeakSecretPosterID,
	WeakSecretOtherChar,
}

// weakSecretKindNames are the subtest names.
var weakSecretKindNames = map[WeakSecretKind]string{
	WeakSecretShort:     "short_42_chars",
	WeakSecretStdPlus:   "std_base64_plus",
	WeakSecretStdSlash:  "std_base64_slash",
	WeakSecretPadded:    "padded_equals",
	WeakSecretPosterID:  "poster_id_shaped",
	WeakSecretOtherChar: "other_disallowed_char",
}

// String returns the kind's subtest name.
func (k WeakSecretKind) String() string {
	if s, ok := weakSecretKindNames[k]; ok {
		return s
	}
	return fmt.Sprintf("WeakSecretKind(%d)", int(k))
}

// posterIDRandomBytes is WeakSecretPosterID's random length: 40 hex
// characters, so `ContractInstance:U<hex>` is longer than
// config.AdminSecretMinLength and only its shape makes it weak.
const posterIDRandomBytes = 20

// weakSecretOtherChar is WeakSecretOtherChar's disallowed character.
const weakSecretOtherChar = '.'

// NewWeakSecret returns a fresh value failing the strength rule for
// exactly the reason kind names.
func NewWeakSecret(tb testing.TB, kind WeakSecretKind) TestSecret {
	tb.Helper()
	switch kind {
	case WeakSecretShort:
		return newTestSecret(strongSecretText(tb)[:config.AdminSecretMinLength-1])
	case WeakSecretStdPlus:
		return newTestSecret(stdBase64With(tb, '+', '/'))
	case WeakSecretStdSlash:
		return newTestSecret(stdBase64With(tb, '/', '+'))
	case WeakSecretPadded:
		return newTestSecret(base64.URLEncoding.EncodeToString(randomBytes(tb, adminSecretRandomBytes)))
	case WeakSecretPosterID:
		native := "U" + strings.ToUpper(hex.EncodeToString(randomBytes(tb, posterIDRandomBytes)))
		return newTestSecret(ContractInstance + ":" + native)
	case WeakSecretOtherChar:
		return newTestSecret(withCharAt(tb, strongSecretText(tb), weakSecretOtherChar))
	default:
		tb.Fatalf("testkit.NewWeakSecret: unknown kind %d", int(kind))
		return TestSecret{}
	}
}

// stdBase64With returns 32 random bytes in unpadded standard base64 with
// every drop character turned into keep and keep forced at one random
// position, so the value holds keep and never drop.
func stdBase64With(tb testing.TB, keep, drop byte) string {
	tb.Helper()
	s := strings.ReplaceAll(base64.RawStdEncoding.EncodeToString(randomBytes(tb, adminSecretRandomBytes)), string(drop), string(keep))
	return withCharAt(tb, s, keep)
}

// withCharAt returns s with the byte at one random position replaced by
// c.
func withCharAt(tb testing.TB, s string, c byte) string {
	tb.Helper()
	b := []byte(s)
	b[randomIndex(tb, len(b))] = c
	return string(b)
}

// SecretsVariant is the shape of the secrets file WriteSecretsFile
// writes. The zero value is SecretsValid.
type SecretsVariant int

// Secrets file variants; see the file comment.
const (
	SecretsValid SecretsVariant = iota
	SecretsAbsent
	SecretsNoAdminKey
	SecretsEmptyAdmin
	SecretsGroupBits
	SecretsOtherBits
	SecretsDirectory
	SecretsSymlink
	SecretsParseFailure
	SecretsDuplicateKey
)

// secretsVariantNames are the subtest names.
var secretsVariantNames = map[SecretsVariant]string{
	SecretsValid:        "valid",
	SecretsAbsent:       "absent",
	SecretsNoAdminKey:   "no_admin_key",
	SecretsEmptyAdmin:   "empty_admin_value",
	SecretsGroupBits:    "group_bits",
	SecretsOtherBits:    "other_bits",
	SecretsDirectory:    "directory",
	SecretsSymlink:      "symlink",
	SecretsParseFailure: "parse_failure",
	SecretsDuplicateKey: "duplicate_key",
}

// String returns the variant's subtest name.
func (v SecretsVariant) String() string {
	if s, ok := secretsVariantNames[v]; ok {
		return s
	}
	return fmt.Sprintf("SecretsVariant(%d)", int(v))
}

// Secrets file constants.
const (
	// SecretsFileMode is the mode of every file variant except the
	// permission ones.
	SecretsFileMode os.FileMode = 0o600
	// SecretsGroupBitsMode and SecretsOtherBitsMode are the permission
	// variants' modes.
	SecretsGroupBitsMode os.FileMode = 0o640
	SecretsOtherBitsMode os.FileMode = 0o604
	// SecretsBadLine is the line of the parse variants' failing entry.
	SecretsBadLine = 3
	// SecretsUnusedKey is a well-formed key recall does not use.
	SecretsUnusedKey = "recall_test_unused"
	// SecretsOverrideFileName is the override location's file name;
	// unlike config.SecretsFileName so an override is never mistaken
	// for the default.
	SecretsOverrideFileName = "override-secrets.env"
	// secretsHeaderLine is every file variant's first line.
	secretsHeaderLine = "# recall secrets (test fixture)"
	// secretsDirMode is the mode of the directories the writer creates.
	secretsDirMode os.FileMode = 0o700
	// SecretsTokenKey and SecretsTokenKeyOther are the secrets-file keys
	// connector tokens are written under (a connectors.yaml token_key
	// names one of them).
	SecretsTokenKey      = "connector_token"
	SecretsTokenKeyOther = "connector_token_other"
)

// SecretsToken is one token entry of a secrets file.
type SecretsToken struct {
	// Key is the secrets-file key, a testkit constant such as
	// SecretsTokenKey.
	Key string
	// Value is the run-time generated token.
	Value TestSecret
}

// SecretsFixture describes the secrets file WriteSecretsFile writes. The
// zero value is a valid file holding a fresh strong admin secret at the
// default location under a fresh test-owned config home.
type SecretsFixture struct {
	// Variant is the file's shape.
	Variant SecretsVariant

	// AdminSecret is the admin value written (a weak one for the
	// insecure state). Zero means a fresh NewAdminSecret.
	AdminSecret TestSecret

	// AtOverride writes the file at an override path named by
	// RECALL_SECRETS_FILE instead of the default location.
	AtOverride bool

	// ConfigHome is the test-owned XDG_CONFIG_HOME to use. Empty means a
	// fresh tb.TempDir().
	ConfigHome string

	// Tokens are written after the admin entry, one line each; none
	// means the file has no token key.
	Tokens []SecretsToken
}

// WrittenSecrets is the secrets file WriteSecretsFile wrote.
type WrittenSecrets struct {
	// Variant is what was written.
	Variant SecretsVariant

	// Path is the secrets file's path (where it would be for
	// SecretsAbsent).
	Path string

	// ConfigHome is the test-owned XDG_CONFIG_HOME.
	ConfigHome string

	// AdminSecret is the admin value written, or that the variant would
	// have written.
	AdminSecret TestSecret

	// BadLine is SecretsBadLine for SecretsParseFailure and
	// SecretsDuplicateKey, 0 otherwise.
	BadLine int

	// Env is the pins pointing a recall child at the file:
	// XDG_CONFIG_HOME=<ConfigHome> and RECALL_SECRETS_FILE=<Path> at an
	// override, or empty at the default location.
	Env []string

	// Tokens maps each token key written to its current value; nil when
	// the variant wrote no file (SecretsAbsent, SecretsDirectory) or no
	// token.
	Tokens map[string]TestSecret

	// filePath is the regular file holding the lines (Path, or the
	// symlink's target); "" when the variant wrote no file.
	filePath string
	// lines is the file's current content.
	lines []string
}

// Token returns the current value written under key, failing tb when
// the file has no such key.
func (w *WrittenSecrets) Token(tb testing.TB, key string) TestSecret {
	tb.Helper()
	v, ok := w.Tokens[key]
	if !ok {
		tb.Fatalf("testkit.WrittenSecrets.Token: no token under key %q", key)
	}
	return v
}

// RotateToken rewrites the secrets file with key's entry set to value,
// appending it when the key was missing. The rewrite is atomic (a
// temporary file in the same directory, renamed over the file) and
// keeps the file's current mode (read just before the rewrite, so a
// chmod since the write is kept). It fails tb for a variant that wrote no file
// or an invalid key.
func (w *WrittenSecrets) RotateToken(tb testing.TB, key string, value TestSecret) {
	tb.Helper()
	if w.filePath == "" {
		tb.Fatalf("testkit.WrittenSecrets.RotateToken: variant %s wrote no file", w.Variant)
	}
	if err := checkTokenKey(key); err != nil {
		tb.Fatalf("testkit.WrittenSecrets.RotateToken: %v", err)
	}
	entry := key + "=" + value.Reveal()
	lines := append([]string(nil), w.lines...)
	replaced := false
	for i, l := range lines {
		if k, _, ok := strings.Cut(l, "="); ok && k == key && i > 0 {
			lines[i], replaced = entry, true
			break
		}
	}
	if !replaced {
		lines = append(lines, entry)
	}
	// The file's current mode, not the mode it was written with: a test
	// may have chmod-ed it since.
	info, err := os.Stat(w.filePath)
	if err != nil {
		tb.Fatalf("testkit.WrittenSecrets.RotateToken: %v", err)
	}
	if err := replaceSecretsFile(w.filePath, lines, info.Mode().Perm()); err != nil {
		// The error names the path and the operation, never the content.
		tb.Fatalf("testkit.WrittenSecrets.RotateToken: %v", err)
	}
	w.lines = lines
	if w.Tokens == nil {
		w.Tokens = map[string]TestSecret{}
	}
	w.Tokens[key] = value
}

// RemoveToken atomically removes one token entry, preserving the admin entry
// and the file's current permissions. An absent key is a no-op.
func (w *WrittenSecrets) RemoveToken(tb testing.TB, key string) {
	tb.Helper()
	if w.filePath == "" {
		tb.Fatalf("testkit.WrittenSecrets.RemoveToken: no file")
	}
	if err := checkTokenKey(key); err != nil {
		tb.Fatalf("testkit.WrittenSecrets.RemoveToken: %v", err)
	}
	var lines []string
	for i, line := range w.lines {
		k, _, ok := strings.Cut(line, "=")
		if i > 0 && ok && k == key {
			continue
		}
		lines = append(lines, line)
	}
	info, err := os.Stat(w.filePath)
	if err != nil {
		tb.Fatalf("testkit.WrittenSecrets.RemoveToken: %v", err)
	}
	if err := replaceSecretsFile(w.filePath, lines, info.Mode().Perm()); err != nil {
		tb.Fatalf("testkit.WrittenSecrets.RemoveToken: %v", err)
	}
	w.lines = lines
	delete(w.Tokens, key)
}

// checkTokenKey refuses a token key that is not a valid secrets-file
// key or is the admin key.
func checkTokenKey(key string) error {
	if !config.ValidSecretsKey(key) || key == config.AdminSecretKey {
		return fmt.Errorf("token key %q is not a valid secrets-file key other than %s", key, config.AdminSecretKey)
	}
	return nil
}

// replaceSecretsFile writes lines to a temporary file beside path at
// mode and renames it over path.
func replaceSecretsFile(path string, lines []string, mode os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".secrets-rotate-*")
	if err != nil {
		return fmt.Errorf("create temporary file beside %s: %w", path, err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath) // best effort; the directory is test-owned
		return fmt.Errorf("close %s: %w", tmpPath, err)
	}
	if err := writeSecretsLines(tmpPath, lines, mode); err != nil {
		_ = os.Remove(tmpPath) // best effort; the directory is test-owned
		return fmt.Errorf("write %s: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath) // best effort; the directory is test-owned
		return fmt.Errorf("rename over %s: %w", path, err)
	}
	return nil
}

// Setenv applies Env to this process for the rest of the test.
func (w *WrittenSecrets) Setenv(t *testing.T) {
	t.Helper()
	for _, kv := range w.Env {
		name, value, _ := strings.Cut(kv, "=")
		t.Setenv(name, value)
	}
}

// secretsEnv returns the two pins.
func secretsEnv(configHome, override string) []string {
	return []string{
		config.ConfigHomeEnvVar + "=" + configHome,
		config.SecretsFileEnvVar + "=" + override,
	}
}

// WriteSecretsFile writes the secrets file f describes; see the file
// comment. It fails tb on any error.
func WriteSecretsFile(tb testing.TB, f SecretsFixture) *WrittenSecrets {
	tb.Helper()
	w, err := writeSecretsFile(tb, f)
	if err != nil {
		tb.Fatalf("testkit.WriteSecretsFile: %v", err)
	}
	return w
}

// writeSecretsFile is WriteSecretsFile returning its error.
func writeSecretsFile(tb testing.TB, f SecretsFixture) (*WrittenSecrets, error) {
	tb.Helper()
	if _, ok := secretsVariantNames[f.Variant]; !ok {
		return nil, fmt.Errorf("unknown variant %d", int(f.Variant))
	}
	w := &WrittenSecrets{Variant: f.Variant, ConfigHome: f.ConfigHome, AdminSecret: f.AdminSecret}
	if w.ConfigHome == "" {
		w.ConfigHome = tb.TempDir()
	}
	if w.AdminSecret.IsZero() {
		w.AdminSecret = NewAdminSecret(tb)
	}
	override := ""
	if f.AtOverride {
		w.Path = filepath.Join(tb.TempDir(), SecretsOverrideFileName)
		override = w.Path
	} else {
		w.Path = config.SecretsFilePathIn(w.ConfigHome)
		if err := os.MkdirAll(filepath.Dir(w.Path), secretsDirMode); err != nil {
			return nil, err
		}
	}
	w.Env = secretsEnv(w.ConfigHome, override)

	// Tokens are checked for every variant, but recorded in w.Tokens
	// only by a variant that writes a file holding them.
	var tokenLines []string
	var tokens map[string]TestSecret
	for _, t := range f.Tokens {
		if err := checkTokenKey(t.Key); err != nil {
			return nil, err
		}
		if _, dup := tokens[t.Key]; dup {
			return nil, fmt.Errorf("token key %q given twice", t.Key)
		}
		if tokens == nil {
			tokens = map[string]TestSecret{}
		}
		tokens[t.Key] = t.Value
		tokenLines = append(tokenLines, t.Key+"="+t.Value.Reveal())
	}

	admin := config.AdminSecretKey + "=" + w.AdminSecret.Reveal()
	lines := []string{secretsHeaderLine, admin}
	mode := SecretsFileMode
	switch f.Variant {
	case SecretsAbsent:
		return w, nil
	case SecretsDirectory:
		return w, os.Mkdir(w.Path, secretsDirMode)
	case SecretsSymlink:
		target := filepath.Join(tb.TempDir(), config.SecretsFileName)
		lines = append(lines, tokenLines...)
		if err := writeSecretsLines(target, lines, mode); err != nil {
			return nil, err
		}
		w.filePath, w.lines, w.Tokens = target, lines, tokens
		return w, os.Symlink(target, w.Path)
	case SecretsNoAdminKey:
		lines[1] = SecretsUnusedKey + "=" + strongSecretText(tb)
	case SecretsEmptyAdmin:
		lines[1] = config.AdminSecretKey + "="
	case SecretsGroupBits:
		mode = SecretsGroupBitsMode
	case SecretsOtherBits:
		mode = SecretsOtherBitsMode
	case SecretsParseFailure:
		lines = append(lines, config.AdminSecretKey)
		w.BadLine = SecretsBadLine
	case SecretsDuplicateKey:
		lines = append(lines, admin)
		w.BadLine = SecretsBadLine
	}
	lines = append(lines, tokenLines...)
	if err := writeSecretsLines(w.Path, lines, mode); err != nil {
		return w, err
	}
	w.filePath, w.lines, w.Tokens = w.Path, lines, tokens
	return w, nil
}

// writeSecretsLines writes lines to path at exactly mode (chmod after
// create, so the umask cannot narrow the permission variants).
func writeSecretsLines(path string, lines []string, mode os.FileMode) error {
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), SecretsFileMode); err != nil {
		return err
	}
	return os.Chmod(path, mode)
}

// startServeSecrets writes opts.Secrets for StartServe and returns the
// written file, or nil when opts.Secrets is nil. It refuses an opts.Env
// that sets a pinned variable and a file inside the state directory.
func startServeSecrets(tb testing.TB, opts ServeOptions) (*WrittenSecrets, error) {
	tb.Helper()
	if opts.Secrets == nil {
		return nil, nil
	}
	for _, kv := range opts.Env {
		name, _, _ := strings.Cut(kv, "=")
		if name == config.ConfigHomeEnvVar || name == config.SecretsFileEnvVar {
			return nil, fmt.Errorf("testkit.StartServe: ServeOptions.Env sets %s while ServeOptions.Secrets is set; use SecretsFixture.ConfigHome", name)
		}
	}
	w, err := writeSecretsFile(tb, *opts.Secrets)
	if err != nil {
		return nil, fmt.Errorf("testkit.StartServe: write secrets file: %w", err)
	}
	state, err := filepath.Abs(opts.StateDir)
	if err != nil {
		return nil, err
	}
	if rel, err := filepath.Rel(state, w.Path); err == nil && !strings.HasPrefix(rel, "..") {
		return nil, errors.New("testkit.StartServe: the secrets file lies inside the state directory")
	}
	return w, nil
}

// CountSecretMatches returns how many times the raw values of the
// non-zero secrets occur in data, summed over secrets. An empty or
// whitespace-only value is skipped.
func CountSecretMatches(data []byte, secrets ...TestSecret) int {
	n := 0
	for _, s := range secrets {
		if s.IsZero() || strings.TrimSpace(s.Reveal()) == "" {
			continue
		}
		n += bytes.Count(data, []byte(s.Reveal()))
	}
	return n
}

// AssertNoSecrets fails tb (Errorf) when data holds the raw value of any
// non-zero secret, naming only location and the match count.
func AssertNoSecrets(tb testing.TB, location string, data []byte, secrets ...TestSecret) {
	tb.Helper()
	if n := CountSecretMatches(data, secrets...); n > 0 {
		tb.Errorf("%s holds a test secret value: %d match(es)", location, n)
	}
}

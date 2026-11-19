package config

// The secrets file and the admin secret.
//
// # Location
//
// The secrets file is recall's one store for secret values. Its path is
// the value of SecretsFileEnvVar when that is set and non-empty;
// otherwise it is SecretsFileName in recall's config directory, resolved
// exactly as supervisor.yaml's is:
//
//	${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env
//
// SecretsFilePath is the one resolver and SecretsFilePathIn the one
// spelling below a config home. A relative override is made absolute
// against the working directory.
//
// # Load checks
//
// LoadSecretsFile loads the file only when every check passes, in this
// order; the first failure decides, and the file is then not used at
// all:
//
//  1. a missing file is not an error: nothing is loaded and there is no
//     message (the admin secret is absent);
//  2. the path must name a regular file, judged without following a
//     link, so a symlink, a directory or a FIFO fails;
//  3. the file must be owned by the running user (checked through
//     SecretsLoadOptions.OwnedByCurrentUser, a seam so a test can drive
//     a mismatch without root);
//  4. no group or other permission bit may be set (0600 or stricter);
//  5. the file must lie neither inside the state directory nor inside a
//     git work tree (a directory, at the file's directory or above it,
//     that has a .git file or a .git directory holding a HEAD entry;
//     a .git file counts regardless of its contents or target). Only a
//     missing HEAD permits a .git directory; any other HEAD lookup
//     error refuses the file. Both locations are judged on the path
//     with links in its directories resolved;
//  6. the file must be readable (a path whose metadata cannot be read
//     at all fails here too, having nothing for checks 2-5 to judge).
//     Checks 3-5 run on the path's own metadata even when opening the
//     file fails, so a 0600 file owned by another user reports the
//     owner, not "cannot be read";
//  7. every line must parse (the format below).
//
// Every failure is a *SecretsFileError whose Error() names the file's
// path and the problem (for a parse failure, the number of the first
// line that fails) and never any content of the file.
//
// # Format
//
// One entry per line. Leading and trailing spaces and tabs are ignored,
// as is a trailing carriage return. A blank line and a line whose first
// character is '#' are skipped. Every other line is KEY=value: the key
// is the text before the first '=', and the value everything after it,
// each with surrounding spaces and tabs removed. The value is taken
// verbatim otherwise: quotes are part of it, and '#' after the '=' is
// not a comment. A line fails to parse when it has no '=', when its key
// is not a valid key (ValidSecretsKey), when its value holds a control
// character other than tab or is not valid UTF-8, or when its key
// repeats an earlier line's.
//
// Well-formed keys recall does not use are accepted and ignored. Slack
// token keys are named by the operator in connectors.yaml (token_key),
// so the parser cannot know the full key set; rejecting unknown keys
// would make the secrets file depend on the connector config. A mistyped
// admin key therefore reads as an absent admin secret.
//
// # Never printed
//
// A loaded value is held as a Secret, whose value sits behind a pointer
// in an unexported field and whose every rendering (fmt verbs, String,
// GoString, JSON and text marshalling) is SecretPlaceholder. A
// reflective print of a struct holding one shows only an address.
// Secret.Reveal is the one way to the value; see its comment for who may
// call it.
//
// # The admin secret
//
// AdminSecretKey names the admin secret. LoadAdminSecret resolves the
// path, loads the file and classifies the outcome as exactly one
// AdminSecretState:
//
//   - absent: no file, no admin key in it, or an empty value;
//   - rejected: the file failed a load check or the parse;
//   - insecure: the value fails the strength rule: fewer than
//     AdminSecretMinLength characters, a character outside the URL-safe
//     base64 alphabet (A-Z, a-z, 0-9, '-', '_'), or a value that parses
//     as a poster ID (ident.ParsePosterID);
//   - present: otherwise. Admin is enabled only in this state.
//
// Rejected and insecure carry a fixed message (AdminSecret.Message): the
// load error's text, or AdminSecretInsecureMessage. Neither echoes the
// value or its length.
//
// Who reads the file is decided by the callers (cmd/recall): serve at
// start and the caller-resolving CLI commands, in a connector deployment
// or under a config error (never in open mode), plus the one documented
// exception, the operator's `recall secrets check-exposure`, which reads
// it in any deployment and only counts its values (secretsmatch.go).
// Nothing in this package reads it on its own.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/ident"
)

// SecretsFileEnvVar names another path for the secrets file. Unset or
// empty means the default location (SecretsFilePath). It names a path,
// never a secret.
const SecretsFileEnvVar = "RECALL_SECRETS_FILE"

// SecretsFileName is the secrets file's name inside recall's config
// directory.
const SecretsFileName = "secrets.env"

// AdminSecretKey is the secrets-file key holding the admin secret.
const AdminSecretKey = "admin_secret"

// AdminSecretMinLength is the shortest admin secret the strength rule
// accepts: the unpadded URL-safe base64 length of 32 random bytes.
const AdminSecretMinLength = 43

// SecretPlaceholder is the fixed text every rendering of a Secret
// produces.
const SecretPlaceholder = "[redacted]"

// AdminSecretInsecureMessage is the fixed message for an insecure admin
// secret. It never carries the value or its length.
const AdminSecretInsecureMessage = "admin is disabled: the admin secret in the secrets file is insecure; " +
	"it must be at least 43 characters, all from the URL-safe base64 alphabet (A-Z, a-z, 0-9, '-', '_')"

// secretsGroupOtherBits are the permission bits the file may not have.
const secretsGroupOtherBits fs.FileMode = 0o077

// SecretsFilePath returns the secrets file's path: the value of
// SecretsFileEnvVar when set and non-empty (made absolute), otherwise
// $XDG_CONFIG_HOME/recall/secrets.env, or ~/.config/recall/secrets.env
// when XDG_CONFIG_HOME is unset or empty. It never touches the
// filesystem.
func SecretsFilePath() (string, error) {
	if override := os.Getenv(SecretsFileEnvVar); override != "" {
		abs, err := filepath.Abs(override)
		if err != nil {
			return "", fmt.Errorf("resolve secrets file path from %s: %w", SecretsFileEnvVar, err)
		}
		return abs, nil
	}
	home, err := configHome()
	if err != nil {
		return "", fmt.Errorf("resolve secrets file path: %w", err)
	}
	return SecretsFilePathIn(home), nil
}

// SecretsFilePathIn returns the secrets file's default path under the
// config home configHome: configHome/recall/secrets.env. It is the one
// spelling of that path; SecretsFilePath resolves the config home (or
// the override) and calls it. Pure: no environment, no filesystem.
func SecretsFilePathIn(configHome string) string {
	return filepath.Join(configHome, ConfigDirName, SecretsFileName)
}

// ValidSecretsKey reports whether name is a valid secrets-file key: an
// ASCII letter or '_' followed by ASCII letters, digits and '_'.
func ValidSecretsKey(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c == '_', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// Secret is one loaded secret value. The zero value holds nothing. Its
// renderings never show the value; see the file comment.
//
// Copies share the pointed-to value, which is never written after
// loading, so a Secret is safe to copy and to share across goroutines.
type Secret struct {
	// v points at the value; nil means nothing. It is a pointer, not a
	// string, so a reflective print of an enclosing struct shows an
	// address, never the value.
	v *string
}

// newSecret holds value as a Secret. An empty value is the zero Secret.
func newSecret(value string) Secret {
	if value == "" {
		return Secret{}
	}
	return Secret{v: &value}
}

// IsSet reports whether the Secret holds a non-empty value.
func (s Secret) IsSet() bool { return s.v != nil }

// Reveal returns the value ("" for the zero Secret). It exists for the
// three consumers that must use it: core's caller gate, which compares a
// declared caller with the admin secret in constant time; the
// operator's secrets-exposure check (cmd/recall), which sends the admin
// secret as the caller header of its own status call to the local MCP
// port; and serve's connector token provider (internal/serve), which
// hands a connector instance's token to that connector's client for its
// requests' Authorization header. Nothing else calls it, and its result
// is never logged, stored, rendered, put into an error, or passed to a
// process's arguments or environment.
func (s Secret) Reveal() string { return s.value() }

// value is Reveal for this package's own use (classifying the admin
// secret), so Reveal's callers outside it stay countable.
func (s Secret) value() string {
	if s.v == nil {
		return ""
	}
	return *s.v
}

// String returns SecretPlaceholder.
func (s Secret) String() string { return SecretPlaceholder }

// GoString returns SecretPlaceholder, so %#v never shows the value.
func (s Secret) GoString() string { return SecretPlaceholder }

// Format writes SecretPlaceholder for every verb and flag.
func (s Secret) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, SecretPlaceholder)
}

// MarshalJSON renders the Secret as the JSON string SecretPlaceholder.
func (s Secret) MarshalJSON() ([]byte, error) {
	return json.Marshal(SecretPlaceholder)
}

// MarshalText renders the Secret as SecretPlaceholder.
func (s Secret) MarshalText() ([]byte, error) {
	return []byte(SecretPlaceholder), nil
}

// SecretsFile is a loaded secrets file: every entry it holds, keyed by
// key name, values held as Secrets.
type SecretsFile struct {
	path   string
	values map[string]Secret
}

// Path returns the path the file was loaded from.
func (f *SecretsFile) Path() string {
	if f == nil {
		return ""
	}
	return f.path
}

// Lookup returns key's value and whether the file has the key. A key
// with an empty value is present with the zero Secret.
func (f *SecretsFile) Lookup(key string) (Secret, bool) {
	if f == nil {
		return Secret{}, false
	}
	s, ok := f.values[key]
	return s, ok
}

// SecretsFileProblem is one reason the secrets file was not loaded. The
// zero value is not a problem.
type SecretsFileProblem int

// Secrets file problems, in check order.
const (
	SecretsFileNotRegular SecretsFileProblem = iota + 1
	SecretsFileNotOwned
	SecretsFileGroupOrOtherAccess
	SecretsFileInStateDir
	SecretsFileInGitWorkTree
	SecretsFileUnreadable
	SecretsFileMalformedLine
	SecretsFileDuplicateKey
)

// secretsFileProblemLabels holds each problem's fixed, content-free
// text.
var secretsFileProblemLabels = map[SecretsFileProblem]string{
	SecretsFileNotRegular:         "not a regular file (a symlink, directory or other special file is never loaded)",
	SecretsFileNotOwned:           "not owned by the user running recall",
	SecretsFileGroupOrOtherAccess: "group or other permission bits are set (run chmod 600 on it)",
	SecretsFileInStateDir:         "it lies inside the state directory (move it outside)",
	SecretsFileInGitWorkTree:      "it lies inside a git work tree (.git file or .git directory with HEAD at or above its directory; move it outside every repository)",
	SecretsFileUnreadable:         "it cannot be read",
	SecretsFileMalformedLine:      "the line is not blank, a comment or KEY=value with a valid key",
	SecretsFileDuplicateKey:       "the line repeats a key of an earlier line",
}

// String returns the problem's fixed text.
func (p SecretsFileProblem) String() string {
	if s, ok := secretsFileProblemLabels[p]; ok {
		return s
	}
	return fmt.Sprintf("SecretsFileProblem(%d)", int(p))
}

// SecretsFileError is the secrets file's load failure: the file is not
// used. Error() names the path, the problem and, for a parse failure,
// the line; it never carries content of the file.
type SecretsFileError struct {
	// Path is the secrets file's path.
	Path string

	// Problem is what failed.
	Problem SecretsFileProblem

	// Line is the 1-based number of the first line that fails to parse,
	// for SecretsFileMalformedLine and SecretsFileDuplicateKey; 0
	// otherwise.
	Line int
}

// Error returns the fixed message.
func (e *SecretsFileError) Error() string {
	if e.Line > 0 {
		return fmt.Sprintf("secrets file %q not loaded: line %d: %s", e.Path, e.Line, e.Problem)
	}
	return fmt.Sprintf("secrets file %q not loaded: %s", e.Path, e.Problem)
}

// SecretsLoadOptions tunes LoadSecretsFile and LoadAdminSecret.
type SecretsLoadOptions struct {
	// StateDir is the state directory the file may not lie inside.
	// Empty skips that check.
	StateDir string

	// OwnedByCurrentUser reports whether the file described by fi is
	// owned by the running user. Nil means the real check (the file's
	// owner uid equals os.Getuid()). It is the seam a test uses to
	// drive an ownership mismatch without root.
	OwnedByCurrentUser func(fi fs.FileInfo) bool
}

// LoadSecretsFile loads the secrets file at path. It returns (nil, nil)
// when no file exists there, the loaded file when every check passes
// (see the file comment), and otherwise a *SecretsFileError, with
// nothing loaded.
func LoadSecretsFile(path string, opts SecretsLoadOptions) (*SecretsFile, error) {
	fail := func(p SecretsFileProblem) (*SecretsFile, error) {
		return nil, &SecretsFileError{Path: path, Problem: p}
	}
	linfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return fail(SecretsFileUnreadable)
	}
	if !linfo.Mode().IsRegular() {
		return fail(SecretsFileNotRegular)
	}

	// Open without following a link, then check the opened file itself
	// so a swap between the Lstat and the open is caught. When the open
	// fails, the owner, mode and location checks still run, on the
	// Lstat info, so their problem (which comes first in check order)
	// wins over "cannot be read": a root-owned 0600 file reports its
	// owner.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if p := secretsMetadataProblem(path, linfo, opts); p != 0 {
			return fail(p)
		}
		return fail(SecretsFileUnreadable)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !os.SameFile(linfo, info) || !info.Mode().IsRegular() {
		return fail(SecretsFileUnreadable)
	}
	if p := secretsMetadataProblem(path, info, opts); p != 0 {
		return fail(p)
	}

	data, err := io.ReadAll(f)
	if err != nil {
		return fail(SecretsFileUnreadable)
	}
	values, line, problem := parseSecrets(data)
	if problem != 0 {
		return nil, &SecretsFileError{Path: path, Problem: problem, Line: line}
	}
	return &SecretsFile{path: path, values: values}, nil
}

// secretsMetadataProblem runs load checks 3-5 (see the file comment) on
// fi, the metadata of the file at path: the owner, the group and other
// permission bits, then the location. It returns the first problem, or
// 0 when all pass.
func secretsMetadataProblem(path string, fi fs.FileInfo, opts SecretsLoadOptions) SecretsFileProblem {
	owned := opts.OwnedByCurrentUser
	if owned == nil {
		owned = ownedByCurrentUser
	}
	if !owned(fi) {
		return SecretsFileNotOwned
	}
	if fi.Mode().Perm()&secretsGroupOtherBits != 0 {
		return SecretsFileGroupOrOtherAccess
	}
	return secretsLocationProblem(path, opts.StateDir)
}

// ownedByCurrentUser is the real ownership check: the file's owner uid
// is the process's uid. A FileInfo without a uid fails closed.
func ownedByCurrentUser(fi fs.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return false
	}
	return int(st.Uid) == os.Getuid()
}

// secretsLocationProblem returns SecretsFileInStateDir or
// SecretsFileInGitWorkTree when path lies inside stateDir or inside a
// git work tree, and 0 otherwise. Links in path's directories and in
// stateDir are resolved first. A directory that cannot be resolved is
// judged as written.
func secretsLocationProblem(path, stateDir string) SecretsFileProblem {
	dir := canonicalDir(filepath.Dir(path))
	if stateDir != "" {
		state := canonicalDir(stateDir)
		if within(dir, state) {
			return SecretsFileInStateDir
		}
	}
	for d := dir; ; {
		gitPath := filepath.Join(d, ".git")
		if info, err := os.Lstat(gitPath); err == nil {
			if !info.IsDir() {
				return SecretsFileInGitWorkTree
			}
			if _, err := os.Lstat(filepath.Join(gitPath, "HEAD")); !errors.Is(err, fs.ErrNotExist) {
				return SecretsFileInGitWorkTree
			}
		}
		parent := filepath.Dir(d)
		if parent == d {
			break
		}
		d = parent
	}
	return 0
}

// canonicalDir returns dir absolute, cleaned and with links resolved,
// or as absolute and cleaned as it can be when resolution fails.
func canonicalDir(dir string) string {
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return filepath.Clean(dir)
}

// within reports whether dir is root or lies below it.
func within(dir, root string) bool {
	rel, err := filepath.Rel(root, dir)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// parseSecrets parses the file's bytes (format in the file comment). On
// failure it returns the 1-based number of the first failing line and
// the problem; it never looks at a value beyond validating it.
func parseSecrets(data []byte) (map[string]Secret, int, SecretsFileProblem) {
	values := map[string]Secret{}
	for i, raw := range strings.Split(string(data), "\n") {
		line := strings.Trim(strings.TrimSuffix(raw, "\r"), " \t")
		if line == "" || line[0] == '#' {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		key = strings.Trim(key, " \t")
		value = strings.Trim(value, " \t")
		if !ok || !ValidSecretsKey(key) || !validSecretValue(value) {
			return nil, i + 1, SecretsFileMalformedLine
		}
		if _, dup := values[key]; dup {
			return nil, i + 1, SecretsFileDuplicateKey
		}
		values[key] = newSecret(value)
	}
	return values, 0, 0
}

// validSecretValue reports whether value is valid UTF-8 with no control
// character other than tab.
func validSecretValue(value string) bool {
	if !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if (r < 0x20 && r != '\t') || r == 0x7f {
			return false
		}
	}
	return true
}

// AdminSecretState is the admin secret's state as status reports it:
// exactly one of the four constants below.
type AdminSecretState string

// Admin secret states.
const (
	// AdminSecretAbsent: no secrets file, no admin key in it, or an
	// empty value.
	AdminSecretAbsent AdminSecretState = "absent"

	// AdminSecretRejected: the secrets file failed a load check or the
	// parse, so nothing in it is used.
	AdminSecretRejected AdminSecretState = "rejected"

	// AdminSecretInsecure: the value fails the strength rule; admin is
	// disabled.
	AdminSecretInsecure AdminSecretState = "insecure"

	// AdminSecretPresent: the value passes the strength rule; admin is
	// enabled.
	AdminSecretPresent AdminSecretState = "present"
)

// AdminSecret is the classified admin secret. The zero value is absent
// with admin disabled, so a deployment that never loaded the file has
// no admin.
type AdminSecret struct {
	state   AdminSecretState
	message string
	secret  Secret
}

// State returns the state; the zero AdminSecret is AdminSecretAbsent.
func (a AdminSecret) State() AdminSecretState {
	if a.state == "" {
		return AdminSecretAbsent
	}
	return a.state
}

// Message returns the fixed message for a rejected or insecure state
// (the load error's text, or AdminSecretInsecureMessage), and "" for
// absent and present. It never carries the value.
func (a AdminSecret) Message() string { return a.message }

// Enabled reports whether admin is enabled: only in AdminSecretPresent.
func (a AdminSecret) Enabled() bool { return a.state == AdminSecretPresent }

// Secret returns the admin secret when admin is enabled, and the zero
// Secret otherwise.
func (a AdminSecret) Secret() Secret {
	if !a.Enabled() {
		return Secret{}
	}
	return a.secret
}

// ClassifyAdminSecret classifies a raw admin secret value: empty is
// absent, a value failing the strength rule is insecure (with
// AdminSecretInsecureMessage), anything else is present.
func ClassifyAdminSecret(value string) AdminSecret {
	switch {
	case value == "":
		return AdminSecret{state: AdminSecretAbsent}
	case !adminSecretStrong(value):
		return AdminSecret{state: AdminSecretInsecure, message: AdminSecretInsecureMessage}
	default:
		return AdminSecret{state: AdminSecretPresent, secret: newSecret(value)}
	}
}

// LoadAdminSecret resolves the secrets file's path (SecretsFilePath),
// loads it (LoadSecretsFile) and classifies its admin secret. A path
// that cannot be resolved (no override, no XDG_CONFIG_HOME and no home
// directory) means there is no file: absent.
func LoadAdminSecret(opts SecretsLoadOptions) AdminSecret {
	path, err := SecretsFilePath()
	if err != nil {
		return AdminSecret{state: AdminSecretAbsent}
	}
	f, err := LoadSecretsFile(path, opts)
	if err != nil {
		return AdminSecret{state: AdminSecretRejected, message: err.Error()}
	}
	return f.AdminSecret()
}

// AdminSecret classifies the loaded file's admin secret
// (ClassifyAdminSecret); a nil file (none exists) is absent.
func (f *SecretsFile) AdminSecret() AdminSecret {
	s, _ := f.Lookup(AdminSecretKey)
	return ClassifyAdminSecret(s.value())
}

// adminSecretStrong is the strength rule: at least
// AdminSecretMinLength characters, every one from the URL-safe base64
// alphabet, and not a well-formed poster ID.
func adminSecretStrong(value string) bool {
	if len(value) < AdminSecretMinLength {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	if _, err := ident.ParsePosterID(value); err == nil {
		return false
	}
	return true
}

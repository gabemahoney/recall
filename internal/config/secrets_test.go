package config_test

// Tests: the secrets file and the admin secret in secrets.go at the unit level, next to the loader.
//
// Every secret value here is generated at run time by testkit
// (NewAdminSecret, NewAdminSecretOfLength, NewWeakSecret) or derived from
// one (SecretWithAt); none is a constant and none is printed. The one
// hand-written admin value is whitespace (blankAdmin), not a secret.
// Every file lives in a test-owned
// directory, written by testkit.WriteSecretsFile where a variant fits and
// by writeSecretsLines (this file) for hand-built line sets. Each test
// pins HOME, XDG_CONFIG_HOME and RECALL_SECRETS_FILE (pinSecretsEnv), so
// nothing here resolves or reads a developer's real secrets file.
//
// Covered here:
//   - Path resolution: SecretsFilePath under XDG_CONFIG_HOME set, empty
//     and unset (HOME fallback), the override variable winning (absolute
//     and relative), an empty override meaning the default; it creates
//     nothing and agrees with SecretsFilePathIn and testkit's pins.
//   - Load checks: a user-owned 0600 regular file loads; a missing file
//     is (nil, nil); group bits, other bits, a directory, a symlink, a
//     FIFO, an unreadable file, a path inside the state directory (also
//     through a linked state directory) and inside a git work tree
//     (created with testkit.RunGit, also through a linked directory and
//     via a .git file or a .git directory holding HEAD, even when HEAD
//     cannot be checked because of directory permissions) are each refused;
//     an empty .git directory does not block loading. Refusals name the
//     path and the problem; owner mismatch through the
//     SecretsLoadOptions.OwnedByCurrentUser seam; the first failing check
//     decides, also when the file cannot be opened (an owner, permission
//     or location problem then wins over "cannot be read").
//   - Parse: malformed lines and duplicate keys at known lines are not
//     loaded and the message names the path and that line, never file
//     content (including the run-time secret on another line); accepted
//     line forms (extra well-formed key, comments, CRLF, trimming,
//     verbatim values, empty values).
//   - Admin strength: LoadAdminSecret's four states for exactly the
//     inputs and name, both sides of the 43-character
//     boundary, AdminSecretInsecureMessage for every weak kind, and no
//     message echoing a value.
//   - config.Secret and the types holding it never render the value.
//
// Not covered here: which commands read the file and open mode's byte
// identity (cmd/recall secrets-readers test), and how the state reaches
// status (status shapes and the acceptance per-state status test).

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// secretsTestHeader is the first line of every hand-built file, so the
// first entry is line 2 (as in testkit's variants).
const secretsTestHeader = "# secrets_test fixture"

// pinSecretsEnv pins every variable the secrets path depends on to
// test-owned values: the supervisor pins (HOME, XDG_CONFIG_HOME, state)
// plus an empty override.
func pinSecretsEnv(t *testing.T) {
	t.Helper()
	pinSupervisorEnv(t)
	t.Setenv(config.SecretsFileEnvVar, "")
}

// unsetEnv removes name for the rest of the test (t.Setenv first so the
// old value is restored).
func unsetEnv(t *testing.T, name string) {
	t.Helper()
	t.Setenv(name, "")
	if err := os.Unsetenv(name); err != nil {
		t.Fatalf("unset %s: %v", name, err)
	}
}

// writeSecretsLines writes lines joined by eol (plus a trailing eol) to
// the default secrets path under a fresh test-owned config home, at mode
// 0600, and returns the path.
func writeSecretsLines(t *testing.T, eol string, lines ...string) string {
	t.Helper()
	return writeSecretsBytes(t, strings.Join(lines, eol)+eol)
}

// writeSecretsBytes writes data as writeSecretsLines does.
func writeSecretsBytes(t *testing.T, data string) string {
	t.Helper()
	path := config.SecretsFilePathIn(t.TempDir())
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatalf("write secrets file: %v", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("chmod secrets file: %v", err)
	}
	return path
}

// gitRepo runs git init in a fresh test-owned directory through the
// hermetic runner and returns it. A missing git fails the test.
func gitRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	if _, err := testkit.RunGit(repo, "init", "-q"); err != nil {
		t.Fatalf("git init: %v", err)
	}
	return repo
}

func TestSecretsFilePath(t *testing.T) {
	cases := []struct {
		name string
		// env sets the variables under test; base and home do not exist.
		env  func(t *testing.T, base, home string)
		want func(base, home string) string
	}{
		{
			name: "XDG_CONFIG_HOME set",
			env: func(t *testing.T, base, _ string) {
				t.Setenv(config.ConfigHomeEnvVar, filepath.Join(base, "xdg-config"))
			},
			want: func(base, _ string) string { return filepath.Join(base, "xdg-config", "recall", "secrets.env") },
		},
		{
			name: "XDG_CONFIG_HOME empty falls back under HOME",
			env:  func(t *testing.T, _, _ string) { t.Setenv(config.ConfigHomeEnvVar, "") },
			want: func(_, home string) string { return filepath.Join(home, ".config", "recall", "secrets.env") },
		},
		{
			name: "XDG_CONFIG_HOME unset falls back under HOME",
			env:  func(t *testing.T, _, _ string) { unsetEnv(t, config.ConfigHomeEnvVar) },
			want: func(_, home string) string { return filepath.Join(home, ".config", "recall", "secrets.env") },
		},
		{
			name: "override wins over XDG_CONFIG_HOME",
			env: func(t *testing.T, base, _ string) {
				t.Setenv(config.ConfigHomeEnvVar, filepath.Join(base, "xdg-config"))
				t.Setenv(config.SecretsFileEnvVar, filepath.Join(base, "elsewhere", "my-secrets"))
			},
			want: func(base, _ string) string { return filepath.Join(base, "elsewhere", "my-secrets") },
		},
		{
			name: "override wins over the HOME fallback",
			env: func(t *testing.T, base, _ string) {
				unsetEnv(t, config.ConfigHomeEnvVar)
				t.Setenv(config.SecretsFileEnvVar, filepath.Join(base, "elsewhere", "my-secrets"))
			},
			want: func(base, _ string) string { return filepath.Join(base, "elsewhere", "my-secrets") },
		},
		{
			name: "relative override made absolute against the working directory",
			env: func(t *testing.T, base, _ string) {
				t.Chdir(t.TempDir())
				t.Setenv(config.SecretsFileEnvVar, filepath.Join("rel", "my-secrets"))
			},
			want: func(_, _ string) string {
				wd, _ := os.Getwd()
				return filepath.Join(wd, "rel", "my-secrets")
			},
		},
		{
			name: "empty override means the default location",
			env: func(t *testing.T, base, _ string) {
				t.Setenv(config.ConfigHomeEnvVar, filepath.Join(base, "xdg-config"))
				t.Setenv(config.SecretsFileEnvVar, "")
			},
			want: func(base, _ string) string { return filepath.Join(base, "xdg-config", "recall", "secrets.env") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pinSecretsEnv(t)
			base := filepath.Join(t.TempDir(), "absent-base")
			home := filepath.Join(t.TempDir(), "absent-home")
			t.Setenv("HOME", home)
			tc.env(t, base, home)

			got, err := config.SecretsFilePath()
			if err != nil {
				t.Fatalf("SecretsFilePath: %v", err)
			}
			if want := tc.want(base, home); got != want {
				t.Fatalf("SecretsFilePath = %q, want %q", got, want)
			}
			for _, dir := range []string{base, home} {
				if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("SecretsFilePath touched the filesystem: %q exists (err %v)", dir, err)
				}
			}
		})
	}
}

// TestSecretsFilePathIn: the pure helper spells config-home/recall/
// secrets.env, ignores the environment, creates nothing, and agrees with
// SecretsFilePath when XDG_CONFIG_HOME names the same home.
func TestSecretsFilePathIn(t *testing.T) {
	pinSecretsEnv(t)
	home := filepath.Join(t.TempDir(), "absent-config-home")
	want := filepath.Join(home, "recall", "secrets.env")
	t.Setenv(config.SecretsFileEnvVar, filepath.Join(t.TempDir(), "override"))

	if got := config.SecretsFilePathIn(home); got != want {
		t.Fatalf("SecretsFilePathIn(%q) = %q, want %q", home, got, want)
	}
	if _, err := os.Lstat(home); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("SecretsFilePathIn touched the filesystem: %q exists (err %v)", home, err)
	}

	t.Setenv(config.SecretsFileEnvVar, "")
	t.Setenv(config.ConfigHomeEnvVar, home)
	if got, err := config.SecretsFilePath(); err != nil || got != want {
		t.Fatalf("SecretsFilePath = %q, %v; want SecretsFilePathIn's %q", got, err, want)
	}
}

// TestSecretsFilePath_ResolvesTestkitPins: testkit's pins point
// SecretsFilePath at the file the writer wrote, at the default location
// and at the override.
func TestSecretsFilePath_ResolvesTestkitPins(t *testing.T) {
	for _, atOverride := range []bool{false, true} {
		t.Run(fmt.Sprintf("override=%v", atOverride), func(t *testing.T) {
			pinSecretsEnv(t)
			w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{AtOverride: atOverride})
			w.Setenv(t)
			got, err := config.SecretsFilePath()
			if err != nil {
				t.Fatalf("SecretsFilePath: %v", err)
			}
			if got != w.Path {
				t.Fatalf("SecretsFilePath = %q, want the written file %q", got, w.Path)
			}
		})
	}
}

// TestSecretsFilePath_Unresolvable: no override, no XDG_CONFIG_HOME and
// no HOME is an error from the resolver, and LoadAdminSecret reads it as
// absent with no message.
func TestSecretsFilePath_Unresolvable(t *testing.T) {
	pinSecretsEnv(t)
	unsetEnv(t, config.ConfigHomeEnvVar)
	unsetEnv(t, "HOME")
	if got, err := config.SecretsFilePath(); err == nil {
		t.Fatalf("SecretsFilePath = %q, nil; want an error with no home", got)
	}
	a := config.LoadAdminSecret(config.SecretsLoadOptions{})
	if a.State() != config.AdminSecretAbsent || a.Message() != "" || a.Enabled() {
		t.Fatalf("LoadAdminSecret = state %q, message %q, enabled %v; want absent, no message, disabled",
			a.State(), a.Message(), a.Enabled())
	}
}

// loadCase is one LoadSecretsFile row: setup returns the path, options
// and the run-time secrets the file holds (for the absence check).
type loadCase struct {
	name  string
	setup func(t *testing.T) (path string, opts config.SecretsLoadOptions, secrets []testkit.TestSecret)
	// want is the refusal's problem; 0 means the file loads.
	want config.SecretsFileProblem
	// phrase is a fragment the problem's text must hold.
	phrase string
}

// variantSetup writes testkit variant v at the default location.
func variantSetup(v testkit.SecretsVariant) func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
	return func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
		w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: v})
		return w.Path, config.SecretsLoadOptions{}, []testkit.TestSecret{w.AdminSecret}
	}
}

// underSetup writes a valid file with its config home at home(t) and
// options opts(t, home).
func underSetup(home func(t *testing.T) string, opts func(t *testing.T, home string) config.SecretsLoadOptions) func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
	return func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
		h := home(t)
		w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{ConfigHome: h})
		o := config.SecretsLoadOptions{}
		if opts != nil {
			o = opts(t, h)
		}
		return w.Path, o, []testkit.TestSecret{w.AdminSecret}
	}
}

// notOwned is an ownership seam that reports every file as foreign.
func notOwned(fs.FileInfo) bool { return false }

// unopenableSetup writes a valid file, sets its mode to mode (one the
// running user cannot open) and loads it with opts(w). It skips as
// root, which opens any file: these rows pin the checks that run on the
// path's own metadata when the open fails.
func unopenableSetup(mode os.FileMode, opts func(w *testkit.WrittenSecrets) config.SecretsLoadOptions) func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
	return func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
		if os.Geteuid() == 0 {
			t.Skip("root opens a file whatever its mode; the open-failure path needs a non-root user")
		}
		w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
		if err := os.Chmod(w.Path, mode); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		if f, err := os.Open(w.Path); err == nil {
			_ = f.Close()
			t.Fatalf("test-setup: a mode-%04o file opened; the row needs an open failure", mode)
		}
		o := config.SecretsLoadOptions{}
		if opts != nil {
			o = opts(w)
		}
		return w.Path, o, []testkit.TestSecret{w.AdminSecret}
	}
}

func TestLoadSecretsFile_Checks(t *testing.T) {
	cases := []loadCase{
		{
			name:  "user-owned 0600 regular file loads",
			setup: variantSetup(testkit.SecretsValid),
		},
		{
			name: "file at the override location loads",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{AtOverride: true})
				return w.Path, config.SecretsLoadOptions{}, []testkit.TestSecret{w.AdminSecret}
			},
		},
		{
			name:  "group permission bits are refused",
			setup: variantSetup(testkit.SecretsGroupBits),
			want:  config.SecretsFileGroupOrOtherAccess, phrase: "group or other permission bits",
		},
		{
			name:  "other permission bits are refused",
			setup: variantSetup(testkit.SecretsOtherBits),
			want:  config.SecretsFileGroupOrOtherAccess, phrase: "group or other permission bits",
		},
		{
			name: "mode 0644 after writing is refused",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
				if err := os.Chmod(w.Path, 0o644); err != nil {
					t.Fatalf("chmod: %v", err)
				}
				return w.Path, config.SecretsLoadOptions{}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileGroupOrOtherAccess, phrase: "chmod 600",
		},
		{
			name:  "directory is refused",
			setup: variantSetup(testkit.SecretsDirectory),
			want:  config.SecretsFileNotRegular, phrase: "not a regular file",
		},
		{
			name:  "symlink to a valid 0600 file is refused",
			setup: variantSetup(testkit.SecretsSymlink),
			want:  config.SecretsFileNotRegular, phrase: "not a regular file",
		},
		{
			name: "FIFO is refused",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				path := config.SecretsFilePathIn(t.TempDir())
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatalf("mkdir: %v", err)
				}
				if err := syscall.Mkfifo(path, 0o600); err != nil {
					t.Fatalf("mkfifo: %v", err)
				}
				return path, config.SecretsLoadOptions{}, nil
			},
			want: config.SecretsFileNotRegular, phrase: "not a regular file",
		},
		{
			name: "owner mismatch through the ownership seam is refused",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
				return w.Path, config.SecretsLoadOptions{OwnedByCurrentUser: notOwned}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileNotOwned, phrase: "not owned by the user running recall",
		},
		{
			name: "owner-only unreadable file is refused",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				if os.Geteuid() == 0 {
					t.Skip("root reads a mode-0200 file; the unreadable check needs a non-root user")
				}
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
				if err := os.Chmod(w.Path, 0o200); err != nil {
					t.Fatalf("chmod: %v", err)
				}
				return w.Path, config.SecretsLoadOptions{}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileUnreadable, phrase: "cannot be read",
		},
		{
			name:  "owned mode-0000 file is refused as unreadable",
			setup: unopenableSetup(0o000, nil),
			want:  config.SecretsFileUnreadable, phrase: "cannot be read",
		},
		// When the open fails, the owner, permission and location checks
		// still run on the path's metadata, and the first failing one
		// decides over "cannot be read".
		{
			name: "mode-0000 file not owned: ownership decides over unreadable",
			setup: unopenableSetup(0o000, func(*testkit.WrittenSecrets) config.SecretsLoadOptions {
				return config.SecretsLoadOptions{OwnedByCurrentUser: notOwned}
			}),
			want: config.SecretsFileNotOwned, phrase: "not owned by the user running recall",
		},
		{
			name:  "mode-0044 file (unopenable, group and other read): permissions decide over unreadable",
			setup: unopenableSetup(0o044, nil),
			want:  config.SecretsFileGroupOrOtherAccess, phrase: "group or other permission bits",
		},
		{
			name: "mode-0000 file inside the state directory: location decides over unreadable",
			setup: unopenableSetup(0o000, func(w *testkit.WrittenSecrets) config.SecretsLoadOptions {
				return config.SecretsLoadOptions{StateDir: w.ConfigHome}
			}),
			want: config.SecretsFileInStateDir, phrase: "inside the state directory",
		},
		{
			name: "file inside the state directory is refused",
			setup: underSetup(
				func(t *testing.T) string { return filepath.Join(t.TempDir(), "state", "cfg") },
				func(_ *testing.T, home string) config.SecretsLoadOptions {
					return config.SecretsLoadOptions{StateDir: filepath.Dir(home)}
				}),
			want: config.SecretsFileInStateDir, phrase: "inside the state directory",
		},
		{
			name: "file directly in the state directory is refused",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{AtOverride: true})
				return w.Path, config.SecretsLoadOptions{StateDir: filepath.Dir(w.Path)}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileInStateDir, phrase: "inside the state directory",
		},
		{
			name: "file inside the state directory named through a link is refused",
			setup: underSetup(
				func(t *testing.T) string { return filepath.Join(t.TempDir(), "state", "cfg") },
				func(t *testing.T, home string) config.SecretsLoadOptions {
					link := filepath.Join(t.TempDir(), "state-link")
					if err := os.Symlink(filepath.Dir(home), link); err != nil {
						t.Fatalf("symlink: %v", err)
					}
					return config.SecretsLoadOptions{StateDir: link}
				}),
			want: config.SecretsFileInStateDir, phrase: "inside the state directory",
		},
		{
			name: "file beside a state directory sharing its name prefix loads",
			setup: underSetup(
				func(t *testing.T) string { return filepath.Join(t.TempDir(), "state-other") },
				func(_ *testing.T, home string) config.SecretsLoadOptions {
					return config.SecretsLoadOptions{StateDir: filepath.Join(filepath.Dir(home), "state")}
				}),
		},
		{
			name: "file below an empty .git directory loads",
			setup: underSetup(
				func(t *testing.T) string {
					top := t.TempDir()
					if err := os.Mkdir(filepath.Join(top, ".git"), 0o700); err != nil {
						t.Fatalf("mkdir .git: %v", err)
					}
					return filepath.Join(top, "nested", "cfg")
				},
				nil),
		},
		{
			name: "file below a .git directory holding HEAD is refused",
			setup: underSetup(
				func(t *testing.T) string {
					top := t.TempDir()
					gitDir := filepath.Join(top, ".git")
					if err := os.Mkdir(gitDir, 0o700); err != nil {
						t.Fatalf("mkdir .git: %v", err)
					}
					if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), nil, 0o600); err != nil {
						t.Fatalf("write HEAD: %v", err)
					}
					return filepath.Join(top, "nested", "cfg")
				},
				nil),
			want: config.SecretsFileInGitWorkTree, phrase: "inside a git work tree",
		},
		{
			name: "file below a .git directory with inaccessible HEAD is refused",
			setup: underSetup(
				func(t *testing.T) string {
					if os.Geteuid() == 0 {
						t.Skip("root bypasses directory permissions; the HEAD lookup must fail")
					}
					top := t.TempDir()
					gitDir := filepath.Join(top, ".git")
					if err := os.Mkdir(gitDir, 0o700); err != nil {
						t.Fatalf("mkdir .git: %v", err)
					}
					if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), nil, 0o600); err != nil {
						t.Fatalf("write HEAD: %v", err)
					}
					t.Cleanup(func() {
						if err := os.Chmod(gitDir, 0o700); err != nil {
							t.Errorf("restore .git permissions: %v", err)
						}
					})
					if err := os.Chmod(gitDir, 0o000); err != nil {
						t.Fatalf("chmod .git: %v", err)
					}
					if _, err := os.Lstat(filepath.Join(gitDir, "HEAD")); !errors.Is(err, fs.ErrPermission) {
						t.Fatalf("HEAD lookup error = %v; want permission denied", err)
					}
					return filepath.Join(top, "nested", "cfg")
				},
				nil),
			want: config.SecretsFileInGitWorkTree, phrase: "inside a git work tree",
		},
		{
			name: "file inside a git work tree is refused",
			setup: underSetup(
				func(t *testing.T) string { return filepath.Join(gitRepo(t), "nested", "cfg") },
				nil),
			want: config.SecretsFileInGitWorkTree, phrase: "inside a git work tree",
		},
		{
			name: "file at a git work tree's top is refused",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				repo := gitRepo(t)
				admin := testkit.NewAdminSecret(t)
				path := filepath.Join(repo, config.SecretsFileName)
				if err := os.WriteFile(path, []byte(config.AdminSecretKey+"="+admin.Reveal()+"\n"), 0o600); err != nil {
					t.Fatalf("write: %v", err)
				}
				return path, config.SecretsLoadOptions{}, []testkit.TestSecret{admin}
			},
			want: config.SecretsFileInGitWorkTree, phrase: "inside a git work tree",
		},
		{
			name: "file reached through a link into a git work tree is refused",
			setup: underSetup(
				func(t *testing.T) string {
					link := filepath.Join(t.TempDir(), "repo-link")
					if err := os.Symlink(gitRepo(t), link); err != nil {
						t.Fatalf("symlink: %v", err)
					}
					return filepath.Join(link, "cfg")
				},
				nil),
			want: config.SecretsFileInGitWorkTree, phrase: "inside a git work tree",
		},
		{
			name: "file below a directory with a .git file (linked work tree) is refused",
			setup: underSetup(
				func(t *testing.T) string {
					top := t.TempDir()
					if err := os.WriteFile(filepath.Join(top, ".git"), []byte("gitdir: elsewhere\n"), 0o600); err != nil {
						t.Fatalf("write .git file: %v", err)
					}
					return filepath.Join(top, "cfg")
				},
				nil),
			want: config.SecretsFileInGitWorkTree, phrase: "inside a git work tree",
		},
		// The first failing check decides.
		{
			name: "symlink not owned: not-regular decides",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsSymlink})
				return w.Path, config.SecretsLoadOptions{OwnedByCurrentUser: notOwned}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileNotRegular, phrase: "not a regular file",
		},
		{
			name: "group bits not owned: ownership decides",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsGroupBits})
				return w.Path, config.SecretsLoadOptions{OwnedByCurrentUser: notOwned}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileNotOwned, phrase: "not owned",
		},
		{
			name: "other bits inside the state directory: permissions decide",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsOtherBits})
				return w.Path, config.SecretsLoadOptions{StateDir: w.ConfigHome}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileGroupOrOtherAccess, phrase: "group or other permission bits",
		},
		{
			name: "inside both the state directory and a git work tree: state directory decides",
			setup: underSetup(
				func(t *testing.T) string { return filepath.Join(gitRepo(t), "state", "cfg") },
				func(_ *testing.T, home string) config.SecretsLoadOptions {
					return config.SecretsLoadOptions{StateDir: filepath.Dir(home)}
				}),
			want: config.SecretsFileInStateDir, phrase: "inside the state directory",
		},
		{
			name: "malformed line in a group-readable file: permissions decide",
			setup: func(t *testing.T) (string, config.SecretsLoadOptions, []testkit.TestSecret) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsParseFailure})
				if err := os.Chmod(w.Path, 0o640); err != nil {
					t.Fatalf("chmod: %v", err)
				}
				return w.Path, config.SecretsLoadOptions{}, []testkit.TestSecret{w.AdminSecret}
			},
			want: config.SecretsFileGroupOrOtherAccess, phrase: "group or other permission bits",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pinSecretsEnv(t)
			path, opts, secrets := tc.setup(t)
			f, err := config.LoadSecretsFile(path, opts)
			if tc.want == 0 {
				if err != nil {
					t.Fatalf("LoadSecretsFile: %v", err)
				}
				if f == nil {
					t.Fatal("LoadSecretsFile = nil, nil; want the loaded file")
				}
				if f.Path() != path {
					t.Errorf("Path() = %q, want %q", f.Path(), path)
				}
				got, ok := f.Lookup(config.AdminSecretKey)
				if !ok || got.Reveal() != secrets[0].Reveal() {
					t.Errorf("Lookup(%s): found=%v, value matches=%v; want found and matching",
						config.AdminSecretKey, ok, got.Reveal() == secrets[0].Reveal())
				}
				return
			}
			assertRefused(t, f, err, path, tc.want, 0, tc.phrase, secrets...)
		})
	}
}

// assertRefused checks a refusal: nothing loaded, a *SecretsFileError
// with the given path, problem and line, the fixed message naming them,
// and no run-time secret in the message.
func assertRefused(t *testing.T, f *config.SecretsFile, err error, path string, want config.SecretsFileProblem, line int, phrase string, secrets ...testkit.TestSecret) {
	t.Helper()
	if f != nil {
		t.Errorf("LoadSecretsFile returned a file alongside a refusal")
	}
	var sfe *config.SecretsFileError
	if !errors.As(err, &sfe) {
		t.Fatalf("LoadSecretsFile err = %T (%v); want *config.SecretsFileError", err, err)
	}
	if sfe.Path != path || sfe.Problem != want || sfe.Line != line {
		t.Fatalf("SecretsFileError{Path %q, Problem %v, Line %d}; want {%q, %v, %d}",
			sfe.Path, sfe.Problem, sfe.Line, path, want, line)
	}
	if !strings.Contains(want.String(), phrase) {
		t.Errorf("problem text %q lacks %q", want.String(), phrase)
	}
	wantMsg := fmt.Sprintf("secrets file %q not loaded: %s", path, want)
	if line > 0 {
		wantMsg = fmt.Sprintf("secrets file %q not loaded: line %d: %s", path, line, want)
	}
	msg := err.Error()
	if msg != wantMsg {
		t.Errorf("message = %q, want %q", msg, wantMsg)
	}
	if strings.Contains(msg, "\n") {
		t.Errorf("message spans lines: %q", msg)
	}
	testkit.AssertNoSecrets(t, "refusal message", []byte(msg), secrets...)
}

// TestLoadSecretsFile_OwnershipSeam: the seam is consulted with the
// opened file's own FileInfo, and a seam answering true loads the file.
func TestLoadSecretsFile_OwnershipSeam(t *testing.T) {
	pinSecretsEnv(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	var seen []fs.FileInfo
	f, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{
		OwnedByCurrentUser: func(fi fs.FileInfo) bool { seen = append(seen, fi); return true },
	})
	if err != nil || f == nil {
		t.Fatalf("LoadSecretsFile = %v, %v; want the loaded file", f, err)
	}
	if len(seen) != 1 {
		t.Fatalf("seam called %d times, want 1", len(seen))
	}
	want, err := os.Lstat(w.Path)
	if err != nil {
		t.Fatalf("lstat: %v", err)
	}
	if !os.SameFile(seen[0], want) || !seen[0].Mode().IsRegular() {
		t.Errorf("seam got FileInfo %q (mode %v), want the secrets file itself", seen[0].Name(), seen[0].Mode())
	}
}

// TestLoadSecretsFile_Missing: a missing file is no file and no error,
// and the zero result answers lookups with nothing.
func TestLoadSecretsFile_Missing(t *testing.T) {
	pinSecretsEnv(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsAbsent})
	f, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{})
	if f != nil || err != nil {
		t.Fatalf("LoadSecretsFile(missing) = %v, %v; want nil, nil", f, err)
	}
	if s, ok := f.Lookup(config.AdminSecretKey); ok || s.IsSet() || f.Path() != "" {
		t.Errorf("nil SecretsFile: Lookup found=%v set=%v, Path %q; want nothing", ok, s.IsSet(), f.Path())
	}
}

// TestLoadSecretsFile_ParseFailures: each failing line form, at a known
// line, refuses the whole file; the message names the path and the line
// and holds neither the admin secret (line 2) nor the failing line's
// value.
func TestLoadSecretsFile_ParseFailures(t *testing.T) {
	cases := []struct {
		name string
		eol  string
		// lines after the header and the admin entry (so they start at
		// line 3); tok is a run-time value to place in them.
		lines func(tok string) []string
		want  config.SecretsFileProblem
		line  int
	}{
		{"line without '='", "\n", func(tok string) []string { return []string{tok} }, config.SecretsFileMalformedLine, 3},
		{"key starting with a digit", "\n", func(tok string) []string { return []string{"9key=" + tok} }, config.SecretsFileMalformedLine, 3},
		{"key holding a hyphen", "\n", func(tok string) []string { return []string{"bad-key=" + tok} }, config.SecretsFileMalformedLine, 3},
		{"key holding a space", "\n", func(tok string) []string { return []string{"bad key=" + tok} }, config.SecretsFileMalformedLine, 3},
		{"empty key", "\n", func(tok string) []string { return []string{"=" + tok} }, config.SecretsFileMalformedLine, 3},
		{"control character in the value", "\n", func(tok string) []string { return []string{"other=" + tok + "\x01"} }, config.SecretsFileMalformedLine, 3},
		{"DEL in the value", "\n", func(tok string) []string { return []string{"other=" + tok + "\x7f"} }, config.SecretsFileMalformedLine, 3},
		{"invalid UTF-8 in the value", "\n", func(tok string) []string { return []string{"other=" + tok + "\xff"} }, config.SecretsFileMalformedLine, 3},
		{"bare CR inside the value", "\n", func(tok string) []string { return []string{"other=" + tok + "\rx"} }, config.SecretsFileMalformedLine, 3},
		{"malformed after blank and comment lines", "\n", func(tok string) []string { return []string{"", "# note", "   ", tok} }, config.SecretsFileMalformedLine, 6},
		{"malformed line in a CRLF file", "\r\n", func(tok string) []string { return []string{"ok=1", tok} }, config.SecretsFileMalformedLine, 4},
		{"duplicate admin key", "\n", func(tok string) []string { return []string{config.AdminSecretKey + "=" + tok} }, config.SecretsFileDuplicateKey, 3},
		{"duplicate key with different spacing", "\n", func(tok string) []string {
			return []string{testkit.SecretsUnusedKey + "=" + tok, "", "\t" + testkit.SecretsUnusedKey + " = x"}
		}, config.SecretsFileDuplicateKey, 5},
		{"duplicate key with an empty value", "\n", func(tok string) []string { return []string{config.AdminSecretKey + "="} }, config.SecretsFileDuplicateKey, 3},
		{"first failing line decides", "\n", func(tok string) []string {
			return []string{tok, config.AdminSecretKey + "=" + tok}
		}, config.SecretsFileMalformedLine, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pinSecretsEnv(t)
			admin := testkit.NewAdminSecret(t)
			tok := testkit.NewAdminSecret(t)
			lines := append([]string{secretsTestHeader, config.AdminSecretKey + "=" + admin.Reveal()}, tc.lines(tok.Reveal())...)
			path := writeSecretsLines(t, tc.eol, lines...)
			f, err := config.LoadSecretsFile(path, config.SecretsLoadOptions{})
			assertRefused(t, f, err, path, tc.want, tc.line, "line", admin, tok)
			if err != nil {
				for _, key := range []string{config.AdminSecretKey, testkit.SecretsUnusedKey, "9key", "bad-key", "other", secretsTestHeader} {
					if strings.Contains(err.Error(), key) {
						t.Errorf("message holds file content %q", key)
					}
				}
			}
		})
	}
}

// TestLoadSecretsFile_ParseFailureVariants: testkit's two parse variants
// refuse at their BadLine, and LoadAdminSecret reports them rejected with
// the same message.
func TestLoadSecretsFile_ParseFailureVariants(t *testing.T) {
	cases := []struct {
		variant testkit.SecretsVariant
		want    config.SecretsFileProblem
	}{
		{testkit.SecretsParseFailure, config.SecretsFileMalformedLine},
		{testkit.SecretsDuplicateKey, config.SecretsFileDuplicateKey},
	}
	for _, tc := range cases {
		t.Run(tc.variant.String(), func(t *testing.T) {
			pinSecretsEnv(t)
			w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: tc.variant})
			if w.BadLine != testkit.SecretsBadLine {
				t.Fatalf("BadLine = %d, want %d", w.BadLine, testkit.SecretsBadLine)
			}
			f, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{})
			assertRefused(t, f, err, w.Path, tc.want, w.BadLine, "line", w.AdminSecret)
		})
	}
}

// TestLoadSecretsFile_AcceptedForms: the line forms the format accepts,
// each loading exactly the entries listed.
func TestLoadSecretsFile_AcceptedForms(t *testing.T) {
	cases := []struct {
		name string
		eol  string
		// noTrailing drops the final eol.
		noTrailing bool
		// lines and want are built from tok, a run-time value.
		lines func(tok string) []string
		want  func(tok string) map[string]string
	}{
		{
			name: "extra well-formed key loads alongside the admin key",
			eol:  "\n",
			lines: func(tok string) []string {
				return []string{config.AdminSecretKey + "=" + tok, testkit.SecretsUnusedKey + "=x" + tok}
			},
			want: func(tok string) map[string]string {
				return map[string]string{config.AdminSecretKey: tok, testkit.SecretsUnusedKey: "x" + tok}
			},
		},
		{
			name:  "blank, whitespace-only and comment lines are skipped",
			eol:   "\n",
			lines: func(tok string) []string { return []string{"", " \t ", "# c=1", "  # indented", "k=" + tok} },
			want:  func(tok string) map[string]string { return map[string]string{"k": tok} },
		},
		{
			name:  "CRLF line endings",
			eol:   "\r\n",
			lines: func(tok string) []string { return []string{"k=" + tok, "j=2"} },
			want:  func(tok string) map[string]string { return map[string]string{"k": tok, "j": "2"} },
		},
		{
			name:  "spaces and tabs around key and value are trimmed",
			eol:   "\n",
			lines: func(tok string) []string { return []string{" \tk \t= \t" + tok + " \t"} },
			want:  func(tok string) map[string]string { return map[string]string{"k": tok} },
		},
		{
			name: "values are verbatim: quotes, '#', '=' and inner tabs kept",
			eol:  "\n",
			lines: func(tok string) []string {
				return []string{`q="` + tok + `"`, "h=#" + tok, "e=" + tok + "=x", "t=a\tb"}
			},
			want: func(tok string) map[string]string {
				return map[string]string{"q": `"` + tok + `"`, "h": "#" + tok, "e": tok + "=x", "t": "a\tb"}
			},
		},
		{
			name:  "underscore-led and digit-bearing keys",
			eol:   "\n",
			lines: func(tok string) []string { return []string{"_k=" + tok, "K9_x=1"} },
			want:  func(tok string) map[string]string { return map[string]string{"_k": tok, "K9_x": "1"} },
		},
		{
			name:  "empty value is a present key with nothing set",
			eol:   "\n",
			lines: func(string) []string { return []string{"k="} },
			want:  func(string) map[string]string { return map[string]string{"k": ""} },
		},
		{
			name:       "no trailing newline",
			eol:        "\n",
			noTrailing: true,
			lines:      func(tok string) []string { return []string{"k=" + tok} },
			want:       func(tok string) map[string]string { return map[string]string{"k": tok} },
		},
		{
			name:  "header only: an empty file of entries",
			eol:   "\n",
			lines: func(string) []string { return nil },
			want:  func(string) map[string]string { return map[string]string{} },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pinSecretsEnv(t)
			tok := testkit.NewAdminSecret(t).Reveal()
			data := strings.Join(append([]string{secretsTestHeader}, tc.lines(tok)...), tc.eol)
			if !tc.noTrailing {
				data += tc.eol
			}
			path := writeSecretsBytes(t, data)
			f, err := config.LoadSecretsFile(path, config.SecretsLoadOptions{})
			if err != nil {
				t.Fatalf("LoadSecretsFile: %v", err)
			}
			for key, want := range tc.want(tok) {
				got, ok := f.Lookup(key)
				if !ok {
					t.Errorf("Lookup(%q): missing", key)
					continue
				}
				if got.Reveal() != want || got.IsSet() != (want != "") {
					t.Errorf("Lookup(%q): value matches=%v, IsSet=%v; want match and IsSet=%v",
						key, got.Reveal() == want, got.IsSet(), want != "")
				}
			}
			if _, ok := f.Lookup("absent_key"); ok {
				t.Errorf("Lookup(absent_key) found an entry the file does not hold")
			}
		})
	}
}

// adminRow is one admin-strength row: setup writes the file (or not),
// pins the environment, and returns the admin secret written (zero if
// none) plus the expected message.
type adminRow struct {
	name  string
	setup func(t *testing.T) (admin testkit.TestSecret, opts config.SecretsLoadOptions, wantMsg string)
	want  config.AdminSecretState
}

// fixtureAdmin writes fx, pins it and returns its admin secret.
func fixtureAdmin(fx testkit.SecretsFixture, wantMsg string) func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
	return func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
		w := testkit.WriteSecretsFile(t, fx)
		w.Setenv(t)
		return w.AdminSecret, config.SecretsLoadOptions{}, wantMsg
	}
}

// derivedAdmin is fixtureAdmin for a valid file at the default location
// holding the secret derive generates at run time.
func derivedAdmin(derive func(t *testing.T) testkit.TestSecret, wantMsg string) func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
	return func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
		return fixtureAdmin(testkit.SecretsFixture{AdminSecret: derive(t)}, wantMsg)(t)
	}
}

// blankAdmin writes `admin_secret=<blank>` by hand at the default
// location and pins it. blank is whitespace, not a secret, so it is no
// testkit.TestSecret and the row has nothing to look for in output.
func blankAdmin(blank string) func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
	return func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
		path := writeSecretsLines(t, "\n", secretsTestHeader, config.AdminSecretKey+"="+blank)
		t.Setenv(config.ConfigHomeEnvVar, filepath.Dir(filepath.Dir(path)))
		return testkit.TestSecret{}, config.SecretsLoadOptions{}, ""
	}
}

// rejectedAdmin writes fx, applies mutate to its path, pins it, and
// expects the load error's own text as the message.
func rejectedAdmin(fx testkit.SecretsFixture, mutate func(t *testing.T, w *testkit.WrittenSecrets) config.SecretsLoadOptions) func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
	return func(t *testing.T) (testkit.TestSecret, config.SecretsLoadOptions, string) {
		w := testkit.WriteSecretsFile(t, fx)
		opts := config.SecretsLoadOptions{}
		if mutate != nil {
			opts = mutate(t, w)
		}
		w.Setenv(t)
		_, err := config.LoadSecretsFile(w.Path, opts)
		if err == nil {
			t.Fatalf("setup: the file at %q loads; want a refusal", w.Path)
		}
		return w.AdminSecret, opts, err.Error()
	}
}

func TestLoadAdminSecret_StrengthTable(t *testing.T) {
	insecure := config.AdminSecretInsecureMessage
	minLen := config.AdminSecretMinLength
	rows := []adminRow{
		// absent: no file, no admin key, empty value.
		{name: "absent: no secrets file", setup: fixtureAdmin(testkit.SecretsFixture{Variant: testkit.SecretsAbsent}, ""), want: config.AdminSecretAbsent},
		{name: "absent: no secrets file at the override", setup: fixtureAdmin(testkit.SecretsFixture{Variant: testkit.SecretsAbsent, AtOverride: true}, ""), want: config.AdminSecretAbsent},
		{name: "absent: file without the admin key", setup: fixtureAdmin(testkit.SecretsFixture{Variant: testkit.SecretsNoAdminKey}, ""), want: config.AdminSecretAbsent},
		{name: "absent: empty admin value", setup: fixtureAdmin(testkit.SecretsFixture{Variant: testkit.SecretsEmptyAdmin}, ""), want: config.AdminSecretAbsent},
		{name: "absent: whitespace-only admin value", setup: blankAdmin(" \t "), want: config.AdminSecretAbsent},
		// rejected: a load check or the parse failed.
		{name: "rejected: chmod 0644 after writing", setup: rejectedAdmin(testkit.SecretsFixture{}, func(t *testing.T, w *testkit.WrittenSecrets) config.SecretsLoadOptions {
			if err := os.Chmod(w.Path, 0o644); err != nil {
				t.Fatalf("chmod: %v", err)
			}
			return config.SecretsLoadOptions{}
		}), want: config.AdminSecretRejected},
		{name: "rejected: symlink", setup: rejectedAdmin(testkit.SecretsFixture{Variant: testkit.SecretsSymlink}, nil), want: config.AdminSecretRejected},
		{name: "rejected: parse failure", setup: rejectedAdmin(testkit.SecretsFixture{Variant: testkit.SecretsParseFailure}, nil), want: config.AdminSecretRejected},
		{name: "rejected: owner mismatch through the seam", setup: rejectedAdmin(testkit.SecretsFixture{}, func(*testing.T, *testkit.WrittenSecrets) config.SecretsLoadOptions {
			return config.SecretsLoadOptions{OwnedByCurrentUser: notOwned}
		}), want: config.AdminSecretRejected},
		{name: "rejected: inside the state directory passed in the options", setup: rejectedAdmin(testkit.SecretsFixture{}, func(_ *testing.T, w *testkit.WrittenSecrets) config.SecretsLoadOptions {
			return config.SecretsLoadOptions{StateDir: w.ConfigHome}
		}), want: config.AdminSecretRejected},
		{name: "rejected: weak value in a refused file is rejected, not insecure", setup: rejectedAdmin(testkit.SecretsFixture{Variant: testkit.SecretsGroupBits, AdminSecret: testkit.NewWeakSecret(t, testkit.WeakSecretShort)}, nil), want: config.AdminSecretRejected},
		// present: 43 and more URL-safe characters.
		{name: "present: exactly 43 URL-safe characters", setup: fixtureAdmin(testkit.SecretsFixture{}, ""), want: config.AdminSecretPresent},
		{name: "present: exactly 43 at the override location", setup: fixtureAdmin(testkit.SecretsFixture{AtOverride: true}, ""), want: config.AdminSecretPresent},
		{name: "present: 43 characters holding '-' and '_'", setup: derivedAdmin(func(t *testing.T) testkit.TestSecret {
			return testkit.SecretWithAt(t, testkit.SecretWithAt(t, testkit.NewAdminSecret(t), 0, "-"), minLen-1, "_")
		}, ""), want: config.AdminSecretPresent},
		{name: "present: 44 URL-safe characters", setup: derivedAdmin(func(t *testing.T) testkit.TestSecret {
			return testkit.NewAdminSecretOfLength(t, minLen+1)
		}, ""), want: config.AdminSecretPresent},
		{name: "present: 86 URL-safe characters", setup: derivedAdmin(func(t *testing.T) testkit.TestSecret {
			return testkit.NewAdminSecretOfLength(t, 2*minLen)
		}, ""), want: config.AdminSecretPresent},
		// insecure: derived values, then one row per testkit weak kind.
		{name: "insecure: 20 characters", setup: derivedAdmin(func(t *testing.T) testkit.TestSecret {
			return testkit.NewAdminSecretOfLength(t, 20)
		}, insecure), want: config.AdminSecretInsecure},
		{name: "insecure: 43 characters with a space inside", setup: derivedAdmin(func(t *testing.T) testkit.TestSecret {
			return testkit.SecretWithAt(t, testkit.NewAdminSecret(t), 21, " ")
		}, insecure), want: config.AdminSecretInsecure},
		{name: "insecure: 43 characters with a non-ASCII letter", setup: derivedAdmin(func(t *testing.T) testkit.TestSecret {
			return testkit.SecretWithAt(t, testkit.NewAdminSecret(t), minLen-1, "é")
		}, insecure), want: config.AdminSecretInsecure},
	}
	for _, kind := range testkit.WeakSecretKinds {
		rows = append(rows, adminRow{
			name:  "insecure: " + kind.String(),
			setup: fixtureAdmin(testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, kind)}, insecure),
			want:  config.AdminSecretInsecure,
		})
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			pinSecretsEnv(t)
			admin, opts, wantMsg := row.setup(t)
			a := config.LoadAdminSecret(opts)
			if a.State() != row.want {
				t.Fatalf("State() = %q, want %q", a.State(), row.want)
			}
			if a.Message() != wantMsg {
				t.Errorf("Message() = %q, want %q", a.Message(), wantMsg)
			}
			wantEnabled := row.want == config.AdminSecretPresent
			if a.Enabled() != wantEnabled || a.Secret().IsSet() != wantEnabled {
				t.Errorf("Enabled() = %v, Secret().IsSet() = %v; want both %v", a.Enabled(), a.Secret().IsSet(), wantEnabled)
			}
			if wantEnabled && a.Secret().Reveal() != admin.Reveal() {
				t.Errorf("Secret() does not hold the written value")
			}
			testkit.AssertNoSecrets(t, "admin secret message", []byte(a.Message()), admin)
			testkit.AssertNoSecrets(t, "admin secret rendering", []byte(fmt.Sprintf("%v %+v %#v %s", a, a, a, a.Secret())), admin)
		})
	}
}

// TestClassifyAdminSecret_Boundary: the 43-character boundary on both
// sides, through the classifier alone, for each URL-safe value length
// 40 to 46.
func TestClassifyAdminSecret_Boundary(t *testing.T) {
	for n := config.AdminSecretMinLength - 3; n <= config.AdminSecretMinLength+3; n++ {
		want := config.AdminSecretInsecure
		if n >= config.AdminSecretMinLength {
			want = config.AdminSecretPresent
		}
		t.Run(fmt.Sprintf("%d_chars_%s", n, want), func(t *testing.T) {
			value := testkit.NewAdminSecretOfLength(t, n)
			a := config.ClassifyAdminSecret(value.Reveal())
			if a.State() != want {
				t.Fatalf("ClassifyAdminSecret(%d URL-safe chars) = %q, want %q", n, a.State(), want)
			}
			if want == config.AdminSecretInsecure && a.Message() != config.AdminSecretInsecureMessage {
				t.Errorf("Message() = %q, want AdminSecretInsecureMessage", a.Message())
			}
			testkit.AssertNoSecrets(t, "classifier message", []byte(a.Message()), value)
		})
	}
	if a := config.ClassifyAdminSecret(""); a.State() != config.AdminSecretAbsent || a.Message() != "" {
		t.Errorf("ClassifyAdminSecret(\"\") = %q, %q; want absent, no message", a.State(), a.Message())
	}
	var zero config.AdminSecret
	if zero.State() != config.AdminSecretAbsent || zero.Enabled() || zero.Message() != "" || zero.Secret().IsSet() {
		t.Errorf("zero AdminSecret = %q enabled=%v message %q set=%v; want absent, disabled, none",
			zero.State(), zero.Enabled(), zero.Message(), zero.Secret().IsSet())
	}
}

// TestSecret_NeverRendersValue: a loaded config.Secret, and the
// SecretsFile and AdminSecret holding it, render no value under any fmt
// verb, String, GoString or marshalling.
func TestSecret_NeverRendersValue(t *testing.T) {
	pinSecretsEnv(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	f, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{})
	if err != nil {
		t.Fatalf("LoadSecretsFile: %v", err)
	}
	s, _ := f.Lookup(config.AdminSecretKey)
	a := config.LoadAdminSecret(config.SecretsLoadOptions{})
	if !s.IsSet() || !a.Enabled() {
		t.Fatalf("setup: secret set=%v, admin enabled=%v; want both", s.IsSet(), a.Enabled())
	}
	type holder struct {
		Exported   config.Secret
		unexported config.Secret
	}
	h := holder{Exported: s, unexported: s}
	js, err := json.Marshal(h)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if want := `{"Exported":"` + config.SecretPlaceholder + `"}`; string(js) != want {
		t.Errorf("JSON of holder = %s, want %s", js, want)
	}
	text, err := s.MarshalText()
	if err != nil || string(text) != config.SecretPlaceholder {
		t.Errorf("MarshalText = %q, %v; want %q", text, err, config.SecretPlaceholder)
	}
	if s.String() != config.SecretPlaceholder || s.GoString() != config.SecretPlaceholder {
		t.Errorf("String/GoString = %q/%q; want %q", s.String(), s.GoString(), config.SecretPlaceholder)
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%10.3s"} {
		if got := fmt.Sprintf(verb, s); got != config.SecretPlaceholder {
			t.Errorf("Sprintf(%q, secret) = %q, want %q", verb, got, config.SecretPlaceholder)
		}
		for name, v := range map[string]any{"holder": h, "*SecretsFile": f, "AdminSecret": a, "admin Secret()": a.Secret()} {
			testkit.AssertNoSecrets(t, fmt.Sprintf("Sprintf(%q, %s)", verb, name), []byte(fmt.Sprintf(verb, v)), w.AdminSecret)
		}
	}
}

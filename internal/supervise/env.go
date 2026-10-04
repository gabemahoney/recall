package supervise

// Serve's environment allowlist (SR-15.3, SR-15.1).
//
// A supervised child never inherits the supervisor's environment, and the
// supervisor never unsets named variables from it: serve's environment is
// built from an empty map with exactly the entries ServeEnvAllowlist
// defines. Each entry is either a fixed value or passed through by its
// exact name from the supervisor's own environment (only when set and
// non-empty). There is no prefix matching. The global state-directory
// variable is not listed: serve receives its state directory as an
// explicit --state-dir argument.
//
// No Slack token and no other secret-bearing variable is listed, so the
// supervisor reads and passes no secret. Supervised serve therefore runs
// without the legacy Slack tail (it takes serve's no-credentials path);
// foreground `recall serve` remains the way to run the tail.

import (
	"github.com/gabemahoney/recall/internal/config"
)

// ServeEnvPath is the fixed PATH serve receives.
const ServeEnvPath = "/usr/local/bin:/usr/bin:/bin"

// ServeEnvLang is the fixed LANG serve receives.
const ServeEnvLang = "C.UTF-8"

// EnvEntry is one allowlisted variable.
type EnvEntry struct {
	// Name is the variable's exact name.
	Name string

	// Value is the fixed value; used when PassThrough is false.
	Value string

	// PassThrough copies the variable by exact name from the
	// supervisor's environment, when set and non-empty.
	PassThrough bool
}

// ServeEnvAllowlist is the complete definition of serve's environment
// under supervision. Each pass-through name is non-secret.
var ServeEnvAllowlist = []EnvEntry{
	{Name: "HOME", PassThrough: true},
	{Name: "PATH", Value: ServeEnvPath},
	{Name: "LANG", Value: ServeEnvLang},
	{Name: "TMPDIR", PassThrough: true},
	{Name: config.TEIEndpointEnvVar, PassThrough: true},
	{Name: config.LLMEndpointEnvVar, PassThrough: true},
	{Name: config.QueryLogEnvVar, PassThrough: true},
	{Name: config.InvocationLogCapEnvVar, PassThrough: true},
}

// ServeEnvironment builds serve's environment from ServeEnvAllowlist.
// lookup reads the supervisor's own environment (os.LookupEnv in
// production); only the allowlisted names are ever looked up. The result
// is in allowlist order, as "NAME=value" entries.
func ServeEnvironment(lookup func(string) (string, bool)) []string {
	env := make([]string, 0, len(ServeEnvAllowlist))
	for _, e := range ServeEnvAllowlist {
		if !e.PassThrough {
			env = append(env, e.Name+"="+e.Value)
			continue
		}
		if v, ok := lookup(e.Name); ok && v != "" {
			env = append(env, e.Name+"="+v)
		}
	}
	return env
}

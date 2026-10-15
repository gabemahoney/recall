package main

// `recall secrets check-exposure` (Plan open question B; SR-15.2,
// SR-16.7): the operator's count-only search for the secrets file's
// values.
//
// # Scope of this file
//
// Wiring and rendering only. The search itself lives in
// internal/exposure, the value matcher in internal/config
// (secretsmatch.go), the read-only database seams in internal/core, and
// the process reads in internal/supervise (procread.go). This file loads
// the secrets file, resolves the directories, produces the two status
// surfaces' output (the CLI status pipeline in-process, read-only; the
// MCP status tool over the local MCP port) and prints the report.
//
// The command is CLI-only, a documented parity exception like `recall
// supervise`: it is an operator command, not an agent capability, and no
// MCP tool reaches it. It is also the one documented reader of the
// secrets file outside SR-15.1's list.
//
// # Directories
//
//   - State directory: the global --state-dir when given; otherwise
//     serve.state_dir from supervisor.yaml when that file loads (the
//     directory supervised serve writes); otherwise recall's
//     state-directory rules (RECALL_STATE_DIR, else the XDG data
//     default). Resolved without creating anything. A --state-dir given
//     empty or whitespace-only is refused before the check runs, as on
//     every command (statedirflag.go), so "when given" never falls
//     through to the others.
//   - supervisor.yaml: log_dir (one of the log directories searched) and
//     serve.mcp_port (the port the MCP status is fetched from).
//   - The control directory (XDG_STATE_HOME): the control record, the
//     respawn loop's lock and log.
//
// # The secrets file
//
// Loaded through config.SecretsFilePath (RECALL_SECRETS_FILE or the
// default) and config.LoadSecretsFile, with every load check. A file
// that is missing, fails a check, or holds no non-empty value stops the
// command before any search: one fixed message on stderr, exit 1. Every
// non-empty value is then searched for, whatever its key and whatever
// the admin secret's strength state.
//
// # Status without exposing the admin secret
//
// The "as admin" status runs need an enabled admin secret
// (config.AdminSecret.Enabled); otherwise they are not searched. Each
// run carries its caller declaration: none for "undeclared", the admin
// secret for "as admin". The CLI status runs in this process
// (cliStatusOutput: buildStatus, read-only); `recall status` takes no
// caller input today, so cliStatusOutput accepts the declaration but
// does not use it yet, and its "as admin" run is the same pipeline run
// again. When status becomes caller-scoped, passing the declaration on
// keeps the "as admin" location truthful. The MCP status is the
// recall_status tool called over the local MCP port; the admin run sends
// the secret only as the caller header of those loopback HTTP requests
// (newPrincipalClient: no redirect is followed, and the header goes only
// to the configured loopback host:port). The secret is never put in a
// process's arguments or environment, and no other process is started.
//
// # Output and exit
//
// stdout gets exactly one line per location (exposure.Locations order):
// "<location>: <count>" or "<location>: not searched (<reason>)", and
// nothing else. The command never prints, logs or stores a value and
// writes nothing. Exit 0 only when every location was searched and
// every count is 0 (exposure.Clean); exit 1 otherwise, with nothing on
// stderr.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/exposure"
	"github.com/gabemahoney/recall/internal/mcp"
)

// The fixed messages for a secrets file the check cannot search with.
// Each names at most the file's path, never content; each ends with
// nothingSearchedSuffix.
const (
	// secretsPathUnresolvedText: no override, no XDG_CONFIG_HOME and no
	// home directory.
	secretsPathUnresolvedText = "the secrets file's location cannot be resolved"

	// secretsFileMissingFormat: no file at the path (%q).
	secretsFileMissingFormat = "secrets file %q does not exist"

	// secretsFileNoValuesFormat: the file (%q) loaded but holds no
	// non-empty value.
	secretsFileNoValuesFormat = "secrets file %q holds no non-empty value"

	// nothingSearchedSuffix ends every message above and every load-check
	// failure (config.SecretsFileError) the command reports.
	nothingSearchedSuffix = "; nothing searched"
)

// errExposureNotClean ends a run whose report is not clean: exit 1 with
// nothing more printed (the report on stdout says why).
var errExposureNotClean = &reportedError{err: errors.New("secrets exposure check: not every location was searched with a count of 0")}

// mcpStatusCallTimeout bounds the status tool call over MCP; the
// handshake is bounded by DefaultUpstreamConnectTimeout.
const mcpStatusCallTimeout = 30 * time.Second

// newSecretsCmd registers the `secrets` group.
func newSecretsCmd(flags *rootFlags, stdout io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "secrets",
		Short: "Operator checks on recall's secrets file (CLI-only)",
		Long: "Operator commands for recall's secrets file. `check-exposure` counts where the file's values appear " +
			"in recall's logs, databases, status output and processes, without printing any value. " +
			"CLI-only: there is no MCP tool for these commands.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		// The check acts for no caller: the group and every subcommand
		// refuse --principal and --principal-env before doing anything
		// (principal.go).
		Annotations: map[string]string{rejectsCallerFlagsAnnotation: ""},
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(newSecretsCheckExposureCmd(flags, stdout))
	return cmd
}

// newSecretsCheckExposureCmd registers `secrets check-exposure`.
func newSecretsCheckExposureCmd(flags *rootFlags, stdout io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "check-exposure",
		Short: "Count where the secrets file's values appear, never printing one (operator only)",
		Long: "Read the secrets file (" + config.SecretsFileEnvVar + ", else the default location) with its usual load checks " +
			"and search recall's own logs (supervisor, serve, embedder, chunker and respawn loop, rotated files included), " +
			"the query_log, query_results, topic_query_log and invocation_log tables, status output on the CLI and over MCP (undeclared " +
			"and as admin), and the arguments and environment of the respawn loop, the supervisor and each child for " +
			"every non-empty value in it. Prints exactly one line per location, \"<location>: <count>\" or " +
			"\"<location>: not searched (<reason>)\", and nothing else; never prints a value and writes nothing. " +
			"Exits 0 only when every location was searched and every count is 0. A secrets file that is missing, " +
			"fails its load checks or holds no value stops the check with one message and exit 1. " +
			"The state directory is --state-dir when given, else serve.state_dir from supervisor.yaml, else the default. " +
			"Operator only: agents never run it against a live deployment.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runCheckExposure(cmd.Context(), flags, stdout)
		},
	}
}

// runCheckExposure loads the secrets file, runs the check and prints
// the report (see the file comment).
func runCheckExposure(ctx context.Context, flags *rootFlags, stdout io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, cfgErr := loadSupervisorConfigQuiet()

	stateDir, err := exposureStateDir(flags.stateDir, cfg, cfgErr)
	if err != nil {
		// Like every other unusable input: one message, nothing searched.
		return errors.New(err.Error() + nothingSearchedSuffix)
	}

	secrets, matcher, err := loadExposureSecrets(stateDir)
	if err != nil {
		return err
	}
	admin := secrets.AdminSecret()

	controlDir, _ := config.SupervisorControlDir() // "" when unresolvable: exposure reports those locations not searched
	opts := exposure.Options{
		Matcher:    matcher,
		StateDir:   stateDir,
		ControlDir: controlDir,
		Status: func(ctx context.Context, surface exposure.StatusSurface, asAdmin bool) exposure.StatusOutput {
			if asAdmin && !admin.Enabled() {
				return exposure.StatusOutput{Reason: exposure.ReasonAdminNotEnabled}
			}
			// The run's caller: none when undeclared, the admin secret
			// as admin.
			principal := ""
			if asAdmin {
				principal = admin.Secret().Reveal()
			}
			if surface == exposure.StatusCLI {
				caller := core.CallerDeclaration{}
				if asAdmin {
					caller = core.DeclareCaller(principal)
				}
				return cliStatusOutput(ctx, stateDir, caller)
			}
			if cfgErr != nil {
				return exposure.StatusOutput{Reason: exposure.ReasonNoSupervisorConfig}
			}
			return mcpStatusOutput(ctx, cfg.Serve.MCPPort, principal)
		},
	}
	if cfgErr == nil {
		opts.ConfigLogDir = cfg.LogDir
	}

	results := exposure.Check(ctx, opts)
	for _, r := range results {
		if _, err := fmt.Fprintln(stdout, r.Line()); err != nil {
			return fmt.Errorf("secrets check-exposure: write report: %w", err)
		}
	}
	if !exposure.Clean(results) {
		return errExposureNotClean
	}
	return nil
}

// loadSupervisorConfigQuiet loads supervisor.yaml, returning the error
// rather than reporting it: the check reports the locations that need
// the config as not searched.
func loadSupervisorConfigQuiet() (config.SupervisorConfig, error) {
	path, err := config.SupervisorConfigPath()
	if err != nil {
		return config.SupervisorConfig{}, err
	}
	return config.LoadSupervisorConfig(path)
}

// exposureStateDir resolves the state directory without creating it
// (see the file comment).
func exposureStateDir(flagVal string, cfg config.SupervisorConfig, cfgErr error) (string, error) {
	if flagVal == "" && cfgErr == nil && cfg.Serve.StateDir != "" {
		return cfg.Serve.StateDir, nil
	}
	return config.StateDirPath(flagVal)
}

// loadExposureSecrets loads the secrets file with every load check and
// returns it and a matcher over its values when it holds at least one
// non-empty value; otherwise the fixed message (see the constants
// above).
func loadExposureSecrets(stateDir string) (*config.SecretsFile, *config.SecretMatcher, error) {
	path, err := config.SecretsFilePath()
	if err != nil {
		return nil, nil, errors.New(secretsPathUnresolvedText + nothingSearchedSuffix)
	}
	f, err := config.LoadSecretsFile(path, config.SecretsLoadOptions{StateDir: stateDir})
	if err != nil {
		// The load error names only the path and the problem.
		return nil, nil, errors.New(err.Error() + nothingSearchedSuffix)
	}
	if f == nil {
		return nil, nil, fmt.Errorf(secretsFileMissingFormat+nothingSearchedSuffix, path)
	}
	m := f.Matcher()
	if m.Values() == 0 {
		return nil, nil, fmt.Errorf(secretsFileNoValuesFormat+nothingSearchedSuffix, path)
	}
	return f, m, nil
}

// cliStatusOutput produces the CLI status as `recall status` and
// `recall status --json` would print it, read-only and in this process:
// both renderings plus every stderr line.
//
// caller is the run's declaration (the zero value when undeclared, the
// admin secret for the "as admin" run), and the status is scoped to it
// exactly as `recall status` scopes it (SR-14.2): the "as admin" run
// produces admin's status, every conversation row and its lag included.
// It is never printed (core.CallerDeclaration renders only the
// placeholder).
func cliStatusOutput(ctx context.Context, stateDir string, caller core.CallerDeclaration) exposure.StatusOutput {
	var out, errOut bytes.Buffer
	status, err := buildStatus(ctx, stateDir, true, caller, &errOut)
	if err != nil {
		if errors.Is(err, core.ErrNoDatabase) {
			return exposure.StatusOutput{Reason: exposure.ReasonNoDatabase}
		}
		return exposure.StatusOutput{Reason: exposure.ReasonStatusFailed}
	}
	if err := renderStatusTable(&out, status); err != nil {
		return exposure.StatusOutput{Reason: exposure.ReasonStatusFailed}
	}
	if err := renderStatusJSON(&out, status); err != nil {
		return exposure.StatusOutput{Reason: exposure.ReasonStatusFailed}
	}
	out.Write(errOut.Bytes())
	return exposure.StatusOutput{Output: out.Bytes()}
}

// mcpStatusOutput calls the status tool over the local MCP port and
// returns every byte serve sent in reply (response headers and bodies of
// the whole session). A non-empty principal is sent as the caller header
// on every request and goes nowhere else.
func mcpStatusOutput(ctx context.Context, port int, principal string) exposure.StatusOutput {
	capture := &responseCapture{base: http.DefaultTransport}
	endpoint := loopbackMCPEndpoint(port)
	// Neither run follows a redirect; the admin run's header goes only
	// to the loopback host:port (newPrincipalClient).
	hc := &http.Client{Transport: capture, CheckRedirect: refuseRedirect}
	if principal != "" {
		var err error
		if hc, err = newPrincipalClient(capture, endpoint, &principal); err != nil {
			return exposure.StatusOutput{Reason: exposure.ReasonMCPUnreachable}
		}
	}
	client := sdk.NewClient(&sdk.Implementation{Name: "recall-secrets-check-exposure", Version: "1"}, nil)
	transport := &sdk.StreamableClientTransport{
		Endpoint:   endpoint,
		HTTPClient: hc,
	}

	connectCtx, cancelConnect := context.WithTimeout(ctx, DefaultUpstreamConnectTimeout)
	session, err := client.Connect(connectCtx, transport, nil)
	cancelConnect()
	if err != nil {
		return exposure.StatusOutput{Reason: exposure.ReasonMCPUnreachable}
	}
	callCtx, cancelCall := context.WithTimeout(ctx, mcpStatusCallTimeout)
	res, err := session.CallTool(callCtx, &sdk.CallToolParams{Name: mcp.StatusToolName, Arguments: map[string]any{}})
	cancelCall()
	// Closing ends the session's requests, so the capture is complete
	// once it returns. A close failure loses nothing already captured.
	_ = session.Close()
	if err != nil || res == nil || res.IsError {
		return exposure.StatusOutput{Reason: exposure.ReasonMCPStatusFailed}
	}
	return exposure.StatusOutput{Output: capture.bytes()}
}

// responseCapture is an http.RoundTripper that records every response
// header line and every response body byte read through it. The record
// is only ever counted, never printed.
type responseCapture struct {
	base http.RoundTripper

	mu  sync.Mutex
	buf bytes.Buffer
}

// RoundTrip sends req and records the response as it is read.
func (c *responseCapture) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := c.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	for name, values := range resp.Header {
		for _, v := range values {
			c.buf.WriteString(name + ": " + v + "\n")
		}
	}
	c.mu.Unlock()
	resp.Body = &capturedBody{ReadCloser: resp.Body, c: c}
	return resp, nil
}

// bytes returns a copy of everything recorded so far.
func (c *responseCapture) bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bytes.Clone(c.buf.Bytes())
}

// capturedBody records what is read from a response body.
type capturedBody struct {
	io.ReadCloser
	c *responseCapture
}

// Read reads from the body and records the bytes read.
func (b *capturedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.c.mu.Lock()
		b.c.buf.Write(p[:n])
		b.c.mu.Unlock()
	}
	return n, err
}

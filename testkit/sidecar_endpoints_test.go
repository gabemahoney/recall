package testkit

// Tests: the closed sidecar endpoint, the launch check that keeps a recall
// child off the production sidecars, and the guard that a harness serve
// and its CLI children reach no production sidecar.
//
// recall falls back to the production sidecar endpoints
// (config.DefaultTEIEndpoint and config.DefaultLLMEndpoint, 127.0.0.1:8080
// and :8081) when RECALL_TEI_ENDPOINT or RECALL_LLM_ENDPOINT is unset or
// empty, and on a host running a recall stack those are its live
// sidecars. Pinned here:
//
//   - ClosedSidecarEndpoint is a URL both sidecar clients accept, on a
//     port below every testkit picker's band (portBandsFloor) that is no
//     production sidecar port, and a connection to it is refused;
//   - CheckSidecarEnv's cases that hold in every tier: an environment
//     passes with each endpoint's last entry on the pin, a fake's URL, a
//     URL with no port (80 or 443) or a value recall cannot read as an
//     endpoint, and fails, naming each offending variable, when one is
//     unset or empty. Its production-port cases differ by tier, so they
//     are in sidecar_tier_untagged_test.go (refused) and
//     sidecar_tier_exempt_test.go (let through in the release and
//     integration tiers);
//   - checkSupervisedSidecarEnv's cases that hold in every tier: an
//     environment naming no config home, no config file, or a config whose
//     sidecar ports are no production port passes. Its production-port
//     cases are in the tier files too;
//   - the launchers refuse a child whose final environment undoes the pin
//     (StartServe, SpawnStandaloneCLI, the CLI runners through the
//     harness's env or a caller variable, the supervisor harness's
//     launches) and start nothing, and RequireSidecarEnv fails its test
//     instead; the supervisor harness's own environment carries the pin;
//   - the guard: a harness serve started with no sidecar override, and a
//     CLI child the runners start against it, run with both endpoints on
//     ClosedSidecarEndpoint (serve's read from its /proc/<pid>/environ);
//     both status surfaces report the chunker down; and serve holds no
//     TCP connection to a production sidecar port. On a host whose live
//     chunker answers on the default, a serve or CLI that fell back to it
//     reports the chunker up, and serve keeps the probe's connection; on
//     a host with nothing there, only the environment subtests and
//     CheckSidecarEnv catch a fall-back.
//
// The pin's per-variable cases are serve_env_test.go's. Nothing here
// binds or dials a production sidecar port: the guard only reads the
// kernel's socket tables.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/llm"
)

// TestClosedSidecarEndpoint_RefusedOffTheProductionPorts: the endpoint
// every harness pins is accepted by the embedder and chunker clients (so
// their requests fail on the connection, as with no sidecar running), is
// on a port below portBandsFloor, so no testkit picker hands it to a
// subprocess, and no production sidecar's, and a connection to it is
// refused.
func TestClosedSidecarEndpoint_RefusedOffTheProductionPorts(t *testing.T) {
	t.Parallel()
	u, err := url.Parse(ClosedSidecarEndpoint)
	if err != nil {
		t.Fatalf("parse ClosedSidecarEndpoint %q: %v", ClosedSidecarEndpoint, err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil || port < 1 || port >= portBandsFloor {
		t.Errorf("ClosedSidecarEndpoint %q has port %q; want one below portBandsFloor (%d), outside every testkit picker's band",
			ClosedSidecarEndpoint, u.Port(), portBandsFloor)
	}
	if productionSidecarPorts(t)[port] {
		t.Errorf("ClosedSidecarEndpoint %q is on production sidecar port %d", ClosedSidecarEndpoint, port)
	}
	if _, err := llm.New(llm.Options{BaseURL: ClosedSidecarEndpoint}); err != nil {
		t.Errorf("llm.New rejects ClosedSidecarEndpoint: %v", err)
	}
	if _, err := tei.New(tei.Options{BaseURL: ClosedSidecarEndpoint}); err != nil {
		t.Errorf("tei.New rejects ClosedSidecarEndpoint: %v", err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, time.Minute)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("a connection to ClosedSidecarEndpoint %q was accepted; want it refused", ClosedSidecarEndpoint)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("dial ClosedSidecarEndpoint %q: %v; want connection refused", ClosedSidecarEndpoint, err)
	}
}

// The reasons CheckSidecarEnv gives for refusing a variable: stable
// substrings of its per-variable error.
const (
	refusedUnset = "is unset"
	refusedEmpty = "is empty"
	refusedPort  = "production sidecar port"
)

// sidecarEnvCase is a CheckSidecarEnv case: a child's final environment,
// and the variables its refusal names with each one's reason (none: the
// environment passes).
type sidecarEnvCase struct {
	name    string
	env     []string
	refused map[string]string
}

// sidecarEnv returns the entries setting RECALL_TEI_ENDPOINT to tei and
// RECALL_LLM_ENDPOINT to llm.
func sidecarEnv(tei, llm string) []string {
	return []string{config.TEIEndpointEnvVar + "=" + tei, config.LLMEndpointEnvVar + "=" + llm}
}

// runSidecarEnvCases runs CheckSidecarEnv on each case's environment: it
// passes exactly when the case refuses nothing, and a refusal names each
// refused variable on a line with its reason, and no other endpoint
// variable.
func runSidecarEnvCases(t *testing.T, cases []sidecarEnvCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireSidecarVerdict(t, fmt.Sprintf("CheckSidecarEnv(%q)", tc.env), CheckSidecarEnv(tc.env), tc.refused)
		})
	}
}

// requireSidecarVerdict fails t unless err, what's result, is nil when
// refused is empty, and otherwise a refusal naming each refused variable
// on a line with its reason, and no other endpoint variable.
func requireSidecarVerdict(t *testing.T, what string, err error, refused map[string]string) {
	t.Helper()
	if len(refused) == 0 {
		if err != nil {
			t.Fatalf("%s = %v, want nil", what, err)
		}
		return
	}
	if err == nil {
		t.Fatalf("%s = nil, want a refusal naming %v", what, refused)
	}
	lines := strings.Split(err.Error(), "\n")
	for _, name := range sidecarEndpointVars {
		named := slices.IndexFunc(lines, func(l string) bool { return strings.Contains(l, name) })
		reason, isRefused := refused[name]
		switch {
		case isRefused && (named < 0 || !strings.Contains(lines[named], reason)):
			t.Errorf("refusal does not name %s with %q:\n%v", name, reason, err)
		case !isRefused && named >= 0:
			t.Errorf("refusal names %s, whose value passes:\n%v", name, err)
		}
	}
}

// supervisedEnvCase is a checkSupervisedSidecarEnv case: env returns the
// environment a `recall supervise run` child would start with and the
// supervisor config path it names, and refused is what the refusal names
// (none: the environment passes).
type supervisedEnvCase struct {
	name    string
	env     func(t *testing.T) (env []string, path string)
	refused map[string]string
}

// runSupervisedEnvCases runs checkSupervisedSidecarEnv on each case's
// environment, as runSidecarEnvCases does CheckSidecarEnv; a refusal also
// names the config file.
func runSupervisedEnvCases(t *testing.T, cases []supervisedEnvCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env, path := tc.env(t)
			err := checkSupervisedSidecarEnv(env)
			requireSidecarVerdict(t, fmt.Sprintf("checkSupervisedSidecarEnv(%q)", env), err, tc.refused)
			if err != nil && !strings.Contains(err.Error(), path) {
				t.Errorf("refusal does not name the supervisor config %s:\n%v", path, err)
			}
		})
	}
}

// supervisorConfigEnv is a supervisor child's environment naming f's
// config home, as the supervisor harness's does, and f's config path.
func supervisorConfigEnv(f SupervisorConfigFixture) ([]string, string) {
	return []string{f.Env()}, f.Path
}

// writeSupervisorConfigAt writes variant v with opts and returns a
// supervisor child's environment naming it (supervisorConfigEnv).
func writeSupervisorConfigAt(v SupervisorConfigVariant, opts ...SupervisorConfigOption) func(*testing.T) ([]string, string) {
	return func(t *testing.T) ([]string, string) {
		return supervisorConfigEnv(WriteSupervisorConfig(t, v, opts...))
	}
}

// productionSidecarPortsOption puts embedder.port and chunker.port on the
// production defaults (8080, 8081).
func productionSidecarPortsOption() SupervisorConfigOption {
	return WithSupervisorSidecarPorts(config.DefaultEmbedderPort, config.DefaultChunkerPort)
}

// TestCheckSupervisedSidecarEnv: the cases that hold in every tier. An
// environment that names no config home (XDG_CONFIG_HOME and HOME unset
// or empty) or a config home with no supervisor config passes, since the
// supervisor starts nothing then; so does a config whose sidecar ports
// are no production port (the fixture's).
func TestCheckSupervisedSidecarEnv(t *testing.T) {
	t.Parallel()
	runSupervisedEnvCases(t, []supervisedEnvCase{
		{name: "no environment", env: func(*testing.T) ([]string, string) { return nil, "" }},
		{name: "the config home and HOME empty", env: func(*testing.T) ([]string, string) {
			return []string{"LANG=C", config.ConfigHomeEnvVar + "=", "HOME="}, ""
		}},
		{name: "no supervisor config in the config home", env: writeSupervisorConfigAt(SupervisorVariantMissing)},
		{name: "the fixture's sidecar ports", env: writeSupervisorConfigAt(SupervisorVariantFull)},
		{name: "the minimal config's fixture sidecar ports", env: writeSupervisorConfigAt(SupervisorVariantMinimal)},
	})
}

// runSupervisorLaunch builds a supervisor harness with opts on a recorder
// of t, points its hook binary at a path that does not exist, and calls
// launch on it, in a goroutine the recorder's Fatalf ends. It returns the
// recorder: a launch the harness refuses is recorded there, and one it
// let through fails on the exec, starting nothing, so a regression never
// runs recall. A failure building the harness fails t.
func runSupervisorLaunch(t *testing.T, launch func(*SupervisorHarness), opts ...SupervisorHarnessOption) *fatalTB {
	t.Helper()
	rec := &fatalTB{TB: t}
	missing := filepath.Join(t.TempDir(), "recall-never-built")
	built := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		h := NewSupervisorHarness(rec, opts...)
		h.Bins.RecallHook = missing
		built = true
		launch(h)
	}()
	<-done
	if !built {
		t.Fatalf("NewSupervisorHarness: %s", rec.msg)
	}
	return rec
}

// TestCheckSidecarEnv: the cases that hold in every tier. The last entry
// for a name wins, in both directions. A value recall cannot read as an
// endpoint passes, since recall refuses it before dialling anything; the
// premise is checked against recall's own resolvers first.
func TestCheckSidecarEnv(t *testing.T) {
	t.Parallel()
	const (
		badHost  = "http://[::1"    // url.Parse fails: no closing bracket
		noScheme = "127.0.0.1:8081" // url.Parse fails: a colon in the first path segment
		noHost   = "localhost:8081" // parses with scheme "localhost" and no host
	)
	for _, v := range []string{badHost, noScheme, noHost} {
		if _, err := config.ResolveTEIEndpoint(v); err == nil {
			t.Errorf("config.ResolveTEIEndpoint(%q) accepts it; CheckSidecarEnv lets it through as one recall refuses", v)
		}
		if _, err := config.ResolveLLMEndpoint(v); err == nil {
			t.Errorf("config.ResolveLLMEndpoint(%q) accepts it; CheckSidecarEnv lets it through as one recall refuses", v)
		}
	}
	closed := ClosedSidecarEndpoint
	tei, llm := config.TEIEndpointEnvVar, config.LLMEndpointEnvVar
	runSidecarEnvCases(t, []sidecarEnvCase{
		{name: "both pinned closed", env: ClosedSidecarEnv()},
		{name: "both on fakes' URLs", env: sidecarEnv(StartFakeTEIServer(t).URL, StartFakeLlamaServer(t).URL)},
		{name: "a production default then the pin: the later pin wins",
			env: append(sidecarEnv(closed, config.DefaultLLMEndpoint), llm+"="+closed)},
		{name: "URLs with no port, on 80 and 443", env: sidecarEnv("http://localhost", "https://127.0.0.1/v1")},
		{name: "values that do not parse as URLs", env: sidecarEnv(badHost, noScheme)},
		{name: "a value with no host", env: sidecarEnv(noHost, closed)},

		{name: "both unset", refused: map[string]string{tei: refusedUnset, llm: refusedUnset}},
		{name: "LLM unset", env: []string{tei + "=" + closed}, refused: map[string]string{llm: refusedUnset}},
		{name: "LLM set only under a longer name",
			env: []string{tei + "=" + closed, llm + "_OLD=" + closed}, refused: map[string]string{llm: refusedUnset}},
		{name: "TEI empty", env: sidecarEnv("", closed), refused: map[string]string{tei: refusedEmpty}},
		{name: "both empty", env: sidecarEnv("", ""), refused: map[string]string{tei: refusedEmpty, llm: refusedEmpty}},
		{name: "the pin then empty: the later empty entry wins",
			env: append(ClosedSidecarEnv(), llm+"="), refused: map[string]string{llm: refusedEmpty}},
	})
}

// TestLaunchers_RefuseAChildOffThePin: a launcher whose child's final
// environment empties or removes RECALL_LLM_ENDPOINT returns
// CheckSidecarEnv's refusal for that environment and starts no child.
// StartServe returns no harness, and no serve opened the state
// directory's database. SpawnStandaloneCLI returns exit code -1 and no
// output. The CLI runners run against a harness whose binary does not
// exist, so a child they tried to start would fail on the exec instead.
// The supervisor harness pins both endpoints in its own environment, and
// with one emptied through WithSupervisorHarnessEnv its launches fail the
// test with the refusal (its hook binary does not exist either).
// RequireSidecarEnv, for a launcher outside testkit, fails its test on
// the same refusal and lets the pin through.
func TestLaunchers_RefuseAChildOffThePin(t *testing.T) {
	t.Parallel()
	llm := config.LLMEndpointEnvVar
	emptied := []string{llm + "="}
	emptyRefusal := CheckSidecarEnv(append(ClosedSidecarEnv(), emptied...))
	unsetRefusal := CheckSidecarEnv([]string{config.TEIEndpointEnvVar + "=" + ClosedSidecarEndpoint})
	if emptyRefusal == nil || unsetRefusal == nil {
		t.Fatalf("CheckSidecarEnv passes an emptied (%v) or unset (%v) LLM endpoint", emptyRefusal, unsetRefusal)
	}
	wantRefusal := func(t *testing.T, err, want error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), want.Error()) {
			t.Fatalf("error = %v; want one carrying CheckSidecarEnv's refusal %q", err, want)
		}
	}

	t.Run("StartServe", func(t *testing.T) {
		t.Parallel()
		state := t.TempDir()
		h, err := StartServe(t, ServeOptions{StateDir: state, Env: emptied})
		if h != nil {
			t.Errorf("StartServe returned a harness for serve pid %d", h.Cmd.Process.Pid)
		}
		wantRefusal(t, err, emptyRefusal)
		if _, err := os.Stat(config.DBPath(state)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stat the state directory's database: %v; want it absent, as no serve ran", err)
		}
	})

	t.Run("SpawnStandaloneCLI", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		code, out, err := SpawnStandaloneCLI(ctx, t.TempDir(), emptied, "--help")
		wantRefusal(t, err, emptyRefusal)
		if code != -1 || out != nil {
			t.Errorf("SpawnStandaloneCLI = exit %d, %d output byte(s); want -1 and no output, as no child ran", code, len(out))
		}
	})

	runners := []struct {
		name string
		env  []string // the harness's recorded ServeOptions.Env
		run  func(context.Context, *ServeHarness) error
		want error
	}{
		{"RunCLI, harness env empties it", emptied, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLI(ctx, h, SurfaceRequest{Mode: "browse"})
			return err
		}, emptyRefusal},
		{"RunCLIStatusCaller, caller variable empties it", nil, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLIStatusCaller(ctx, h, CallerEnv(llm, ""))
			return err
		}, emptyRefusal},
		{"RunCLICommandOutcome, caller variable unsets it", nil, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLICommandOutcome(ctx, h, CallerEnvUnset(llm), "status")
			return err
		}, unsetRefusal},
		{"RunCLIPoster, harness env empties it", emptied, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLIPoster(ctx, h, PosterRequest{Op: PosterOpList})
			return err
		}, emptyRefusal},
		{"RunCLIPosterHelp, harness env empties it", emptied, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLIPosterHelp(ctx, h, PosterOpList)
			return err
		}, emptyRefusal},
		{"RunCLITopic, harness env empties it", emptied, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLITopic(ctx, h, TopicRequest{Op: TopicOpUsage}, SurfaceCaller{})
			return err
		}, emptyRefusal},
		{"RunCLITopic, caller variable unsets it", nil, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLITopic(ctx, h, TopicRequest{Op: TopicOpUsage}, CallerEnvUnset(llm))
			return err
		}, unsetRefusal},
		{"RunCLITopicHelp, harness env empties it", emptied, func(ctx context.Context, h *ServeHarness) error {
			_, err := RunCLITopicHelp(ctx, h, TopicOpUsage)
			return err
		}, emptyRefusal},
	}
	for _, r := range runners {
		t.Run(r.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			h := &ServeHarness{StateDir: t.TempDir(), BinPath: filepath.Join(t.TempDir(), "recall-never-built"), Env: r.env}
			wantRefusal(t, r.run(ctx, h), r.want)
		})
	}

	t.Run("SupervisorHarness", func(t *testing.T) {
		t.Parallel()
		h := NewSupervisorHarness(t)
		for _, name := range sidecarEndpointVars {
			if got := pinnedChildValue(t, h.Env(), name); got != ClosedSidecarEndpoint {
				t.Errorf("supervisor harness %s = %q, want ClosedSidecarEndpoint %q", name, got, ClosedSidecarEndpoint)
			}
		}
		if err := errors.Join(CheckSidecarEnv(h.Env()), checkSupervisedSidecarEnv(h.Env())); err != nil {
			t.Errorf("the supervisor harness's own environment and config are refused: %v", err)
		}
		launches := []struct {
			name   string
			launch func(*SupervisorHarness)
		}{
			{"RunCLI", func(h *SupervisorHarness) { h.RunCLI(time.Minute, "--help") }},
			{"StartSupervisor", func(h *SupervisorHarness) { h.StartSupervisor() }},
		}
		for _, l := range launches {
			rec := runSupervisorLaunch(t, l.launch, WithSupervisorHarnessEnv(emptied...))
			if !rec.fatal || !strings.Contains(rec.msg, emptyRefusal.Error()) {
				t.Errorf("%s with an emptied endpoint: failed %v with %q; want it failed with %q", l.name, rec.fatal, rec.msg, emptyRefusal)
			}
		}
	})

	t.Run("RequireSidecarEnv", func(t *testing.T) {
		t.Parallel()
		for _, env := range [][]string{ClosedSidecarEnv(), append(ClosedSidecarEnv(), emptied...)} {
			rec := &fatalTB{TB: t}
			done := make(chan struct{})
			go func() {
				defer close(done)
				RequireSidecarEnv(rec, env)
			}()
			<-done
			want := CheckSidecarEnv(env)
			switch {
			case want == nil && rec.fatal:
				t.Errorf("RequireSidecarEnv(%q) failed the test: %s", env, rec.msg)
			case want != nil && (!rec.fatal || !strings.Contains(rec.msg, want.Error())):
				t.Errorf("RequireSidecarEnv(%q): failed %v with %q; want it failed with %q", env, rec.fatal, rec.msg, want)
			}
		}
	})
}

// TestStartServe_ReachesNoProductionSidecar is the guard: a harness serve
// started with no sidecar override never reaches a production sidecar,
// and nor does a CLI child the runners start against it.
//
// The status and connections subtests fire only where a live sidecar
// answers on a production port. On a host with nothing listening on 8080
// or 8081, a serve or CLI child that fell back to the production default
// also reports the chunker down and holds no connection, so both pass. A
// regression on such a host is caught by the environment subtests, which
// read the endpoints serve and the CLI child actually start with, and by
// CheckSidecarEnv, which every launcher runs on a child's final
// environment (TestCheckSidecarEnv, TestLaunchers_RefuseAChildOffThePin).
func TestStartServe_ReachesNoProductionSidecar(t *testing.T) {
	t.Parallel()
	// The store is closed before serve opens it.
	state := Load(t)
	if err := state.Close(); err != nil {
		t.Fatalf("Handle.Close: %v", err)
	}
	h, err := StartServe(t, ServeOptions{StateDir: state.StateDir})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	serveEnv, err := ProcessEnviron(h.Cmd.Process.Pid)
	if err != nil {
		t.Fatalf("read serve's environment: %v", err)
	}
	cli, err := cliCommand(ctx, h, []string{"--state-dir", h.StateDir, "status"}, SurfaceCaller{})
	if err != nil {
		t.Fatalf("CLI child: %v", err)
	}
	envs := []struct {
		process string
		env     []string
	}{
		{"serve", serveEnv},
		{"CLI child", cli.Env},
	}
	for _, e := range envs {
		t.Run(e.process+" environment", func(t *testing.T) {
			for _, name := range []string{config.TEIEndpointEnvVar, config.LLMEndpointEnvVar} {
				if got := pinnedChildValue(t, e.env, name); got != ClosedSidecarEndpoint {
					t.Errorf("%s %s = %q, want ClosedSidecarEndpoint %q", e.process, name, got, ClosedSidecarEndpoint)
				}
			}
		})
	}

	// Each status surface probes the chunker: the CLI child itself, MCP
	// through serve. The fake embedder is up, so a closed chunker decides
	// the ingest reason.
	//
	// Both surfaces probe on serve's real deadline
	// (availability.DefaultProbeTimeout, 500ms). Under load a DB or
	// embedder probe can miss it and hide the chunker reason, or the
	// closed chunker's probe can miss it, so a read whose ingest or query
	// reason is a probe's timeout form is read again, until
	// ProbeBackstopTimeout passes or the test's context ends. The last
	// read must give the bare ReasonChunkerDown: a timeout cannot pass,
	// because a slow live chunker on a production port also reports one.
	t.Run("status", func(t *testing.T) {
		surfaces := []struct {
			name string
			run  func(context.Context, *ServeHarness) (availability.Status, error)
		}{
			{StatusSurfaceCLI, RunCLIStatus},
			{StatusSurfaceMCP, RunMCPStatus},
		}
		deadline := time.Now().Add(ProbeBackstopTimeout)
		for _, s := range surfaces {
			st, err := s.run(ctx, h)
			for err == nil && probeTimedOut(st) && time.Now().Before(deadline) && ctx.Err() == nil {
				st, err = s.run(ctx, h)
			}
			if err != nil {
				t.Fatalf("%s status: %v\n--- serve output ---\n%s", s.name, err, h.Output.String())
			}
			if st.Ingest.Reason != availability.ReasonChunkerDown {
				t.Errorf("%s status ingest = %+v, want reason %q; a chunker probe on the production default reaches a live chunker there",
					s.name, st.Ingest, availability.ReasonChunkerDown)
			}
		}
	})

	// After the probes above: a connection serve dialled to a production
	// sidecar stays open in its client's idle pool.
	t.Run("connections", func(t *testing.T) {
		held, err := heldConnectionsTo(h.Cmd.Process.Pid, productionSidecarPorts(t))
		if err != nil {
			t.Fatalf("read serve's sockets: %v", err)
		}
		if len(held) > 0 {
			t.Errorf("serve holds %d connection(s) to a production sidecar port: %s", len(held), strings.Join(held, "; "))
		}
	})
}

// probeTimedOut reports whether st's ingest or query reason is the
// FormatTimeoutReason form, on serve's deadline, of a probe the status
// reads here: the database, the embedder or the chunker.
func probeTimedOut(st availability.Status) bool {
	for _, reason := range []string{st.Ingest.Reason, st.Query.Reason} {
		for _, r := range []string{availability.ReasonDatabaseUnavailable, availability.ReasonEmbedderDown, availability.ReasonChunkerDown} {
			if reason == availability.FormatTimeoutReason(r, availability.DefaultProbeTimeout) {
				return true
			}
		}
	}
	return false
}

// productionSidecarPorts returns the production sidecar ports: those of
// the default endpoints and the supervisor's default sidecar ports.
func productionSidecarPorts(t *testing.T) map[int]bool {
	t.Helper()
	ports := map[int]bool{config.DefaultEmbedderPort: true, config.DefaultChunkerPort: true}
	for _, endpoint := range []string{config.DefaultTEIEndpoint, config.DefaultLLMEndpoint} {
		u, err := url.Parse(endpoint)
		if err != nil {
			t.Fatalf("parse %q: %v", endpoint, err)
		}
		port, err := strconv.Atoi(u.Port())
		if err != nil {
			t.Fatalf("port of %q: %v", endpoint, err)
		}
		ports[port] = true
	}
	return ports
}

// heldConnectionsTo returns the TCP sockets pid holds whose remote port is
// in ports, one "table local -> remote st state" line each: the rows of
// pid's socket tables (/proc/<pid>/net/tcp and tcp6) whose inode one of
// its descriptors holds.
func heldConnectionsTo(pid int, ports map[int]bool) ([]string, error) {
	fdDir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		return nil, err
	}
	held := map[string]bool{}
	for _, e := range entries {
		target, err := os.Readlink(filepath.Join(fdDir, e.Name()))
		if err != nil {
			continue // closed since the listing
		}
		if ino, ok := strings.CutPrefix(target, "socket:["); ok {
			held[strings.TrimSuffix(ino, "]")] = true
		}
	}
	var out []string
	for _, table := range []string{"tcp", "tcp6"} {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/net/%s", pid, table))
		if errors.Is(err, fs.ErrNotExist) {
			continue // IPv6 disabled
		}
		if err != nil {
			return nil, err
		}
		rows := strings.Split(string(raw), "\n")
		for _, row := range rows[1:] { // rows[0] is the header
			// sl local_address rem_address st tx:rx tr:when retrnsmt uid timeout inode ...
			f := strings.Fields(row)
			if len(f) < 10 || !held[f[9]] {
				continue
			}
			_, hexPort, _ := strings.Cut(f[2], ":")
			if port, err := strconv.ParseUint(hexPort, 16, 16); err == nil && ports[int(port)] {
				out = append(out, fmt.Sprintf("%s %s -> %s st %s", table, f[1], f[2], f[3]))
			}
		}
	}
	return out, nil
}

// Only the config-derived endpoints are exempt while explicitly off;
// inherited/final environment pins and default-on protections still apply.
func TestCheckSupervisedSidecarEnv_SemanticSearchOff(t *testing.T) {
	t.Parallel()
	for _, variant := range []SupervisorConfigVariant{SupervisorVariantServeOnly, SupervisorVariantFull} {
		t.Run(variant.String(), func(t *testing.T) {
			t.Parallel()
			f := WriteSupervisorConfig(t, variant, WithSupervisorSidecarPorts(config.DefaultEmbedderPort, config.DefaultChunkerPort))
			if err := os.MkdirAll(f.StateDir, 0o700); err != nil {
				t.Fatal(err)
			}
			env := append(ClosedSidecarEnv(), f.Env())
			WithSemanticSearchConfig(t, f.StateDir, "off", "")
			cfg, err := config.LoadSupervisorConfig(f.Path)
			if err != nil || !cfg.SemanticSearchOff {
				t.Fatalf("off premise: off=%v err=%v", cfg.SemanticSearchOff, err)
			}
			if err := checkSupervisedSidecarEnv(env); err != nil {
				t.Fatalf("explicitly off config refused: %v", err)
			}
			if err := CheckSidecarEnv(append(env, config.LLMEndpointEnvVar+"=")); err == nil {
				t.Fatal("off config bypassed the final environment pin")
			}
			if variant == SupervisorVariantServeOnly {
				return // On rejects the missing keys before any launch.
			}
			for _, model := range []string{"on", "absent key", "invalid file", "missing file"} {
				switch model {
				case "on":
					WithSemanticSearchConfig(t, f.StateDir, "on", "")
				case "absent key":
					WithConfigModel(t, f.StateDir, SupervisorFixtureModelID)
				case "invalid file":
					WithUnparsableConfig(t, f.StateDir)
				case "missing file":
					if err := os.Remove(config.ModelConfigPath(f.StateDir)); err != nil {
						t.Fatal(err)
					}
				}
				cfg, err := config.LoadSupervisorConfig(f.Path)
				if err != nil || cfg.SemanticSearchOff {
					t.Fatalf("%s premise: off=%v err=%v", model, cfg.SemanticSearchOff, err)
				}
				if err := checkSupervisedSidecarEnv(env); (err == nil) != productionSidecarsAllowed {
					t.Errorf("%s: error=%v; production ports allowed=%v", model, err, productionSidecarsAllowed)
				}
			}
		})
	}
}

// Serial: default-resolved state never exempts production ports, including
// when this process's off snapshot differs from the child's switch.
func TestCheckSupervisedSidecarEnv_UsesChildStateDirectory(t *testing.T) {
	parentState, childState := t.TempDir(), t.TempDir()
	t.Setenv(config.StateDirEnvVar, parentState)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	WithSemanticSearchConfig(t, parentState, "off", "")
	f := WriteSupervisorConfig(t, SupervisorVariantRequiredOnly)
	env := append(ClosedSidecarEnv(), f.Env(), config.StateDirEnvVar+"="+childState)
	for _, value := range []string{"on", "off"} {
		WithSemanticSearchConfig(t, childState, value, "")
		if err := checkSupervisedSidecarEnv(env); (err == nil) != productionSidecarsAllowed {
			t.Fatalf("default-resolved child is %s, but guard error=%v; production ports allowed=%v", value, err, productionSidecarsAllowed)
		}
	}
}

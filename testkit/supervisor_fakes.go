package testkit

// Supervisor fakes: the build of the fake child and the recall hook
// binary.
//
// Scope. This file owns every binary a supervisor test runs. No test file
// outside testkit builds the fake child or the hook binary;
// supervisor_harness.go runs them.
//
//   - The fake child is the main package testkit/supervisorfake/fakechild
//     (protocol: package testkit/supervisorfake). It plays serve (through
//     the hook below) and both sidecars (the harness's config names it as
//     embedder.binary and chunker.binary).
//   - The `nvidia-smi -L` stand-in is the main package
//     testkit/supervisorfake/fakenvidiasmi (protocol and listings:
//     testkit/supervisorfake/nvidiasmi.go).
//   - The hook binary is recall built with internal/supervise's three
//     link-time test-build values: the child executable is the fake, the
//     device-listing program is the nvidia-smi stand-in (so no test-build
//     supervisor can run the real nvidia-smi), and the stop grace is
//     SupervisorHookStopGrace, so a test exercises the SIGTERM-to-SIGKILL
//     escalation without waiting the production grace. Every other
//     behaviour, including the restart policy, is the production one.
//
// No-real-nvidia-smi guarantee: after the build, the hook binary's own
// build information must record the -X setting of
// supervise.NvidiaSMILinkSymbol to the stand-in's path, and the stand-in
// must exist; otherwise EnsureSupervisorFakeBinaries returns an error and
// every harness (NewSupervisorHarness) fails before starting anything.
//
// All three are built once per test process into ONE instance of the
// stable build dir (StableBuildDir + EnsureProcessArtifact, the
// EnsureRecallBinary pattern): the hook binary embeds the fakes' absolute
// paths, so the three are one artifact.

import (
	"debug/buildinfo"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
)

// SupervisorHookStopGrace is the stop grace linked into the hook binary
// (replacing supervise.DefaultStopGrace).
const SupervisorHookStopGrace = 2 * time.Second

// Stable build dir and file names.
const (
	supervisorFakesDirName   = "supervisor-fakes"
	supervisorFakeChildName  = "supervisor-fake-child"
	supervisorRecallHookName = "recall-supervisor-hook"
	supervisorFakeNvidiaSMI  = "supervisor-fake-nvidia-smi"
	supervisorFakeChildPkg   = "./testkit/supervisorfake/fakechild"
	supervisorFakeNvidiaPkg  = "./testkit/supervisorfake/fakenvidiasmi"
	supervisorRecallCmdPkg   = "./cmd/recall"
)

// SupervisorFakeBinaries are the built supervisor test binaries.
type SupervisorFakeBinaries struct {
	// FakeChild is the fake child executable.
	FakeChild string

	// FakeNvidiaSMI is the `nvidia-smi -L` stand-in.
	FakeNvidiaSMI string

	// RecallHook is recall built with the test-build hook pointing at
	// FakeChild and FakeNvidiaSMI.
	RecallHook string
}

var (
	supervisorFakesOnce sync.Once
	supervisorFakesBins SupervisorFakeBinaries
	supervisorFakesErr  error
)

// EnsureSupervisorFakeBinaries builds the fake child and the hook binary
// if this process has not yet, and returns their paths. Errors are
// returned, not fatalled; NewSupervisorHarness fatals on them.
//
// The binaries live in this process's own instance of the stable dir
// (EnsureProcessArtifact), so no other process rebuilds them while this
// one may exec them, and building never waits on another process.
func EnsureSupervisorFakeBinaries() (SupervisorFakeBinaries, error) {
	supervisorFakesOnce.Do(func() {
		dir, err := StableBuildDir(supervisorFakesDirName)
		if err != nil {
			supervisorFakesErr = err
			return
		}
		root, err := moduleRootFromRuntime()
		if err != nil {
			supervisorFakesErr = fmt.Errorf("locate module root: %w", err)
			return
		}
		var bins SupervisorFakeBinaries
		_, supervisorFakesErr = EnsureProcessArtifact(dir, func(inst string) error {
			bins = SupervisorFakeBinaries{
				FakeChild:     filepath.Join(inst, supervisorFakeChildName),
				FakeNvidiaSMI: filepath.Join(inst, supervisorFakeNvidiaSMI),
				RecallHook:    filepath.Join(inst, supervisorRecallHookName),
			}
			ldflags := fmt.Sprintf("-X '%s=%s' -X '%s=%s' -X '%s=%s'",
				supervise.ChildBinaryLinkSymbol, bins.FakeChild,
				supervise.NvidiaSMILinkSymbol, bins.FakeNvidiaSMI,
				supervise.StopGraceLinkSymbol, SupervisorHookStopGrace)
			if err := goBuild(root, bins.FakeChild, supervisorFakeChildPkg); err != nil {
				return err
			}
			if err := goBuild(root, bins.FakeNvidiaSMI, supervisorFakeNvidiaPkg); err != nil {
				return err
			}
			return goBuild(root, bins.RecallHook, supervisorRecallCmdPkg, "-ldflags", ldflags)
		})
		if supervisorFakesErr == nil {
			supervisorFakesErr = RequireNvidiaSMIStandIn(bins)
		}
		if supervisorFakesErr == nil {
			supervisorFakesErr = warmRecallCompileCache(bins.RecallHook)
		}
		if supervisorFakesErr == nil {
			supervisorFakesBins = bins
		}
	})
	return supervisorFakesBins, supervisorFakesErr
}

// goBuild builds pkg (relative to the module root) to out.
func goBuild(root, out, pkg string, flags ...string) error {
	args := append([]string{"build"}, flags...)
	args = append(args, "-o", out, pkg)
	cmd := exec.Command("go", args...)
	cmd.Dir = root
	if combined, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go build %s: %v\n%s", pkg, err, combined)
	}
	return nil
}

// RequireNvidiaSMIStandIn returns an error unless bins.RecallHook's build
// information records the -X setting of supervise.NvidiaSMILinkSymbol to
// bins.FakeNvidiaSMI, an existing executable: the guarantee that the hook
// binary runs the stand-in, never the real nvidia-smi.
func RequireNvidiaSMIStandIn(bins SupervisorFakeBinaries) error {
	info, err := buildinfo.ReadFile(bins.RecallHook)
	if err != nil {
		return fmt.Errorf("read the hook binary's build info: %w", err)
	}
	want := fmt.Sprintf("-X '%s=%s'", supervise.NvidiaSMILinkSymbol, bins.FakeNvidiaSMI)
	found := false
	for _, s := range info.Settings {
		if s.Key == "-ldflags" && strings.Contains(s.Value, want) {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("hook binary %s was not built with %s; it could run the real nvidia-smi", bins.RecallHook, want)
	}
	if fi, err := os.Stat(bins.FakeNvidiaSMI); err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("nvidia-smi stand-in %s is not an executable file (err %v)", bins.FakeNvidiaSMI, err)
	}
	return nil
}

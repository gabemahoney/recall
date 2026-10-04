package testkit

// Supervisor fakes: the build of the fake child and the recall hook
// binary (SR-18.4).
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
// All three are built once per test process into ONE stable build dir
// (StableBuildDir + EnsureStableArtifact, the EnsureRecallBinary
// pattern), under one lock: the hook binary embeds the fakes' absolute
// paths, so the three are one artifact, and taking a single stable lock
// leaves no lock-ordering hazard between them.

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
	supervisorFakesDirName    = "supervisor-fakes"
	supervisorFakeChildName   = "supervisor-fake-child"
	supervisorRecallHookName  = "recall-supervisor-hook"
	supervisorFakeNvidiaSMI   = "supervisor-fake-nvidia-smi"
	supervisorFakeChildPkg    = "./testkit/supervisorfake/fakechild"
	supervisorFakeNvidiaPkg   = "./testkit/supervisorfake/fakenvidiasmi"
	supervisorRecallCmdPkg    = "./cmd/recall"
	supervisorBuildTempPrefix = ".build-tmp-"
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
// Each binary is built to a temporary name in the stable dir and renamed
// into place, under EnsureStableArtifact's exclusive lock; the process
// then keeps a shared lock for its life, so no other process rebuilds
// either binary while this one may exec them. `go build`'s up-to-date
// check keeps a rebuild of unchanged source cheap.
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
		bins := SupervisorFakeBinaries{
			FakeChild:     filepath.Join(dir, supervisorFakeChildName),
			FakeNvidiaSMI: filepath.Join(dir, supervisorFakeNvidiaSMI),
			RecallHook:    filepath.Join(dir, supervisorRecallHookName),
		}
		ldflags := fmt.Sprintf("-X '%s=%s' -X '%s=%s' -X '%s=%s'",
			supervise.ChildBinaryLinkSymbol, bins.FakeChild,
			supervise.NvidiaSMILinkSymbol, bins.FakeNvidiaSMI,
			supervise.StopGraceLinkSymbol, SupervisorHookStopGrace)
		supervisorFakesErr = EnsureStableArtifact(dir, func(dir string) error {
			if err := goBuildInto(root, dir, bins.FakeChild, supervisorFakeChildPkg); err != nil {
				return err
			}
			if err := goBuildInto(root, dir, bins.FakeNvidiaSMI, supervisorFakeNvidiaPkg); err != nil {
				return err
			}
			return goBuildInto(root, dir, bins.RecallHook, supervisorRecallCmdPkg, "-ldflags", ldflags)
		})
		if supervisorFakesErr == nil {
			supervisorFakesErr = RequireNvidiaSMIStandIn(bins)
		}
		if supervisorFakesErr == nil {
			supervisorFakesBins = bins
		}
	})
	return supervisorFakesBins, supervisorFakesErr
}

// goBuildInto builds pkg (relative to the module root) to a temporary
// name in dir and renames it onto out, so a reader never sees a partial
// binary.
func goBuildInto(root, dir, out, pkg string, flags ...string) error {
	tmp := filepath.Join(dir, supervisorBuildTempPrefix+filepath.Base(out))
	args := append([]string{"build"}, flags...)
	args = append(args, "-o", tmp, pkg)
	cmd := exec.Command("go", args...)
	cmd.Dir = root
	if combined, err := cmd.CombinedOutput(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("go build %s: %v\n%s", pkg, err, combined)
	}
	if err := os.Rename(tmp, out); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename %s into place: %w", filepath.Base(out), err)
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

package supervise_test

// Scope: what the supervisor launches for each child (SR-16.3, SR-16.5,
// SR-3.5). A real supervisor (the testkit hook binary) runs the fake as
// serve, embedder and chunker; asserted from the fakes' own records and
// /proc:
//
//   - the sidecars' argv, spelled out here from the config: the embedder
//     gets --model-id <model_id>, --huggingface-hub-cache <model>, its
//     loopback host and port and the configured args; the chunker its
//     model, loopback host and port, the configured args and, last, the
//     layer count its device mode sets (--n-gpu-layers 0 in the default
//     cpu mode; the GPU modes are in chunker_device_test.go);
//   - every process the supervisor runs is one of the configured
//     executables, launched directly (its parent is the supervisor, and
//     the supervisor has no other descendant): no shell, no script;
//   - offline start: the embedder's hub-cache directory is byte-identical
//     before the start and after the stop, and no stub
//     sentence_*_config.json is written anywhere the test owns.
//
// Not here: serve's argv across relaunches (supervisor_test.go); the
// children's environments (env_test.go).

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// argvStubConfigGlob matches the sentence-transformers stub config files
// the supervisor must never write into or beside a hub cache.
const argvStubConfigGlob = "sentence_*_config.json"

// argvHubCacheFiles is a hub-cache-shaped tree for the embedder's model
// directory (relative path to content).
var argvHubCacheFiles = map[string]string{
	"models--example-org--example-embedding-model/refs/main":                        "0000000000000000000000000000000000000000\n",
	"models--example-org--example-embedding-model/snapshots/0000000/config.json":    "{\"model_type\": \"example\"}\n",
	"models--example-org--example-embedding-model/snapshots/0000000/tokenizer.json": "{}\n",
}

// argvTreeEntry is one entry of a directory snapshot.
type argvTreeEntry struct {
	mode    fs.FileMode
	content []byte
}

// argvSnapshot returns every entry below root with its mode and content.
func argvSnapshot(t *testing.T, root string) map[string]argvTreeEntry {
	t.Helper()
	out := map[string]argvTreeEntry{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		e := argvTreeEntry{mode: info.Mode()}
		if info.Mode().IsRegular() {
			if e.content, err = os.ReadFile(path); err != nil {
				return err
			}
		}
		out[rel] = e
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return out
}

// argvStubConfigs returns every file below root matching
// argvStubConfigGlob.
func argvStubConfigs(t *testing.T, root string) []string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ok, _ := filepath.Match(argvStubConfigGlob, d.Name()); ok {
			found = append(found, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return found
}

func TestSupervisorLaunchesConfiguredBinariesWithTheirArgvOffline(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	hubCache := h.Config.Embedder.Model
	for rel, content := range argvHubCacheFiles {
		path := filepath.Join(hubCache, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	before := argvSnapshot(t, hubCache)

	sup := h.StartSupervisor()
	st := h.WaitAllRunning(supStartupBound)

	loopback := "127.0.0.1"
	wantArgv := map[string][]string{
		supervise.ChildEmbedder: append([]string{
			"--model-id", testkit.SupervisorFixtureModelID,
			"--huggingface-hub-cache", hubCache,
			"--hostname", loopback,
			"--port", strconv.Itoa(h.EmbedderPort),
		}, h.Config.Embedder.Args...),
		supervise.ChildChunker: append(append([]string{
			"--model", h.Config.Chunker.Model,
			"--host", loopback,
			"--port", strconv.Itoa(h.ChunkerPort),
		}, h.Config.Chunker.Args...), "--n-gpu-layers", "0"),
	}
	// The configured args are the fixture's, so they are really appended.
	if len(h.Config.Embedder.Args) == 0 || len(h.Config.Chunker.Args) == 0 {
		t.Fatalf("the full variant gives each sidecar args; the argv check would not cover them")
	}
	childPIDs := map[int]string{}
	for _, child := range supervise.SupervisedChildren() {
		cs := st.Children[child]
		rec := h.FakeRecordOf(child, cs.PID)
		childPIDs[cs.PID] = child
		if want, ok := wantArgv[child]; ok {
			if got := strings.Join(rec.Args, "\x00"); got != strings.Join(want, "\x00") {
				t.Errorf("%s argv = %q, want %q", child, rec.Args, want)
			}
		}
		// The executable the kernel ran is the configured one (for serve
		// the hook binary's substitute), with the supervisor as parent.
		exe, err := os.Readlink("/proc/" + strconv.Itoa(cs.PID) + "/exe")
		if err != nil {
			t.Fatalf("%s pid %d executable: %v", child, cs.PID, err)
		}
		if exe != h.Bins.FakeChild {
			t.Errorf("%s pid %d runs %s, want the configured %s", child, cs.PID, exe, h.Bins.FakeChild)
		}
		if rec.PPID != sup.PID {
			t.Errorf("%s pid %d has parent %d, want the supervisor %d (launched directly, no shell)", child, cs.PID, rec.PPID, sup.PID)
		}
	}
	// No other process descends from the supervisor: nothing ran a script.
	for pid := range testkit.ProcessDescendants(sup.PID) {
		if _, ok := childPIDs[pid]; !ok {
			cmd, _ := testkit.ProcessCmdline(pid)
			t.Errorf("supervisor descendant pid %d (%q) is none of its three children", pid, cmd)
		}
	}

	if res := h.RunCLI(supCLIBound, "supervise", "stop"); res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstderr: %s", res.ExitCode, res.Stderr)
	}
	sup.Wait(t, supExitBound)

	after := argvSnapshot(t, hubCache)
	for rel, b := range before {
		a, ok := after[rel]
		switch {
		case !ok:
			t.Errorf("hub cache entry %s removed", rel)
		case a.mode != b.mode || !bytes.Equal(a.content, b.content):
			t.Errorf("hub cache entry %s changed (mode %v -> %v)", rel, b.mode, a.mode)
		}
	}
	for rel := range after {
		if _, ok := before[rel]; !ok {
			t.Errorf("hub cache entry %s appeared", rel)
		}
	}
	for _, root := range []string{h.Root, h.ConfigRoot} {
		if stubs := argvStubConfigs(t, root); len(stubs) != 0 {
			t.Errorf("stub configs written: %v", stubs)
		}
	}
}

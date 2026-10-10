package testkit

// Self-tests for the topics.yaml fixture's replace semantics and the
// TopicsConfig option plumbing that no other test exercises (SR-17.3):
//
//   - TopicsConfigFixture.WriteTo replaces an existing file or directory,
//     and an Absent fixture removes the file and writes nothing;
//   - Options.TopicsConfig: Load writes the fixture into the state
//     directory it prepares (its own or a given one, on the corpus and
//     the JSONL path), and a nil option leaves a file written beforehand
//     byte-identical;
//   - MatrixOptions.TopicsConfig: with NoStart the fixture is in the
//     deployment's state directory, and a nil option writes none there.
//
// No serve process is launched. Not covered here:
// ServeOptions.TopicsConfig and a nil option across serve starts
// (test/acceptance/topics_config_restart_test.go), serve's reaction to the
// file (cmd/recall/serve_startup_failure_test.go), and the loader's
// outcome for each variant (internal/config).

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// assertTopicsConfigState fails unless stateDir's topics.yaml is what f
// writes: absent, an empty directory, or a regular file holding f.Data.
func assertTopicsConfigState(t *testing.T, stateDir string, f TopicsConfigFixture) {
	t.Helper()
	path := config.TopicsConfigPath(stateDir)
	info, err := os.Stat(path)
	switch {
	case f.Absent:
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: stat = %v; want it absent", path, err)
		}
	case err != nil:
		t.Fatalf("%s: stat: %v", path, err)
	case f.Directory:
		if !info.IsDir() {
			t.Errorf("%s: mode %v; want a directory", path, info.Mode())
		} else if entries, err := os.ReadDir(path); err != nil || len(entries) != 0 {
			t.Errorf("%s: entries %v (err %v); want an empty directory", path, entries, err)
		}
	default:
		if !info.Mode().IsRegular() {
			t.Fatalf("%s: mode %v; want a regular file", path, info.Mode())
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s: read: %v", path, err)
		}
		if !bytes.Equal(got, f.Data) {
			t.Errorf("%s holds %q; want fixture %q's %q", path, got, f.Name, f.Data)
		}
	}
}

// assertOnlyTopicsConfig fails unless stateDir holds nothing but what f
// writes: topics.yaml, or no entry at all for an Absent fixture.
func assertOnlyTopicsConfig(t *testing.T, stateDir string, f TopicsConfigFixture) {
	t.Helper()
	assertTopicsConfigState(t, stateDir, f)
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		t.Fatalf("read %s: %v", stateDir, err)
	}
	var names, want []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if !f.Absent {
		want = []string{TopicsConfigFileName}
	}
	if !slices.Equal(names, want) {
		t.Errorf("%s holds %v; want %v", stateDir, names, want)
	}
}

// TestTopicsConfigFixture_WriteToReplaces: WriteTo puts exactly the
// fixture's state at the documented path, whatever was there before,
// and writes nothing else.
func TestTopicsConfigFixture_WriteToReplaces(t *testing.T) {
	t.Parallel()
	valid := TopicsConfigAllPlanted()
	invalid := TopicsConfigCE15NonPositive()
	dir := TopicsConfigInvalidUnreadable()
	absent := TopicsConfigAbsent()
	cases := []struct {
		name   string
		before *TopicsConfigFixture // nil: no topics.yaml beforehand
		write  TopicsConfigFixture
	}{
		{"file replaces an existing file", &valid, invalid},
		{"file replaces an existing directory", &dir, valid},
		{"directory replaces an existing file", &valid, dir},
		{"file into an empty state directory", nil, valid},
		{"absent removes an existing file", &valid, absent},
		{"absent removes an existing directory", &dir, absent},
		{"absent over nothing writes nothing", nil, absent},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			stateDir := t.TempDir()
			if c.before != nil {
				c.before.Write(t, stateDir)
				assertOnlyTopicsConfig(t, stateDir, *c.before)
			}
			if err := c.write.WriteTo(stateDir); err != nil {
				t.Fatalf("WriteTo(%q): %v", c.write.Name, err)
			}
			assertOnlyTopicsConfig(t, stateDir, c.write)
		})
	}
}

// TestLoad_TopicsConfigOption: Options.TopicsConfig is written into the
// state directory Load prepares, before the store opens; a nil option
// leaves the directory's topics.yaml as it was.
func TestLoad_TopicsConfigOption(t *testing.T) {
	t.Parallel()
	valid := TopicsConfigAllPlanted()
	invalid := TopicsConfigCE15NonPositive()
	absent := TopicsConfigAbsent()
	cases := []struct {
		name   string
		jsonl  bool
		given  bool                 // pass a state directory of the test's own
		before *TopicsConfigFixture // written into the given directory first
		option *TopicsConfigFixture
		want   TopicsConfigFixture
	}{
		{name: "corpus: into Load's own state directory", option: &valid, want: valid},
		{name: "JSONL: into Load's own state directory", jsonl: true, option: &valid, want: valid},
		{name: "corpus: into a given state directory", given: true, option: &valid, want: valid},
		{name: "corpus: replaces a file written beforehand", given: true, before: &valid, option: &invalid, want: invalid},
		{name: "JSONL: replaces a file written beforehand", jsonl: true, given: true, before: &valid, option: &invalid, want: invalid},
		{name: "corpus: absent removes a file written beforehand", given: true, before: &valid, option: &absent, want: absent},
		{name: "corpus: nil leaves a file written beforehand byte-identical", given: true, before: &invalid, want: invalid},
		{name: "JSONL: nil leaves a file written beforehand byte-identical", jsonl: true, given: true, before: &valid, want: valid},
		{name: "corpus: nil writes none", want: absent},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			opts := Options{TopicsConfig: c.option}
			if c.jsonl {
				opts.JSONL = &JSONLOptions{}
			}
			if c.given {
				opts.StateDir = t.TempDir()
				if c.before != nil {
					c.before.Write(t, opts.StateDir)
				}
			}
			h := Load(t, opts)
			if c.given && h.StateDir != opts.StateDir {
				t.Fatalf("Load prepared %s; want the given %s", h.StateDir, opts.StateDir)
			}
			assertTopicsConfigState(t, h.StateDir, c.want)
		})
	}
}

// TestStartVisibilityMatrix_TopicsConfigOption: MatrixOptions.TopicsConfig
// is in the deployment's state directory before the first start (NoStart
// here, so no serve runs); a nil option writes no topics.yaml into it.
func TestStartVisibilityMatrix_TopicsConfigOption(t *testing.T) {
	t.Parallel()
	valid := TopicsConfigAllPlanted()
	cases := []struct {
		name   string
		option *TopicsConfigFixture
		want   TopicsConfigFixture
	}{
		{"fixture written", &valid, valid},
		{"nil writes none", nil, TopicsConfigAbsent()},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			d := StartVisibilityMatrix(t, MatrixOptions{TopicsConfig: c.option, NoStart: true})
			if d.Serve != nil {
				t.Fatalf("NoStart deployment has a serve")
			}
			assertTopicsConfigState(t, d.StateDir, c.want)
		})
	}
}

package main

// Startup scaling over the real largest-page acceptance populations. Each
// sample starts the wired serve command in a fresh test-binary process and
// requires an HTTP response from the child-owned MCP listener. Fixture work
// and shutdown are outside the startup timer; no production work is stubbed.
// Repeated measurements live behind the startupmeasure build tag.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/ncruces/go-sqlite3"
)

type startupFile struct {
	name string
	data []byte
	mode fs.FileMode
}

var startupFixtureCache = map[string][]startupFile{}

func startupFixture(t *testing.T, kind string) []startupFile {
	t.Helper()
	if files := startupFixtureCache[kind]; files != nil {
		return files
	}
	caps := testkit.TopicReadLargeCaps()
	cfg := testkit.TopicsConfigOfCaps(caps)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{TopicsConfig: &cfg, NoStart: true})
	op, n := testkit.TopicOpOwners, testkit.TopicReadLargeSize()
	if kind == "small" {
		n = testkit.TopicReadSmallSize()
	} else if kind == "list" {
		op = testkit.TopicOpList
	}
	sets, _ := testkit.TopicReadPagePopulation(op, n)
	seedStart := time.Now()
	d.SeedTopics(t, caps, sets...)
	state := testkit.TopicEmbeddingSnapshot(t, d.StateDir)
	t.Logf("fixture=%s owners=%d seed_seconds=%.6f topic_state=%+v", kind, len(sets), time.Since(seedStart).Seconds(), state)
	var files []startupFile
	err := filepath.WalkDir(d.StateDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(d.StateDir, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		files = append(files, startupFile{rel, data, info.Mode().Perm()})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if artifactDir := os.Getenv("STARTUP_ARTIFACT_DIR"); artifactDir != "" {
		startupCopyFixture(t, files, filepath.Join(artifactDir, "fixture-"+kind))
	}
	startupFixtureCache[kind] = files
	return files
}

func startupStart(t *testing.T, stateDir, artifactDir, kind, phase, llamaURL string, secretsEnv []string) (time.Duration, bool) {
	t.Helper()
	port, err := testkit.PickServePort()
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("%s-%s-%d", kind, phase, time.Now().UnixNano())
	logPath := filepath.Join(artifactDir, name+".log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestServeStartupChild$", "-test.v")
	cmd.Env = append(testkit.HermeticRecallEnv(os.Environ()),
		"STARTUP_CHILD=1", "STARTUP_STATE="+stateDir,
		"STARTUP_LLM="+llamaURL, config.LLMEndpointEnvVar+"="+llamaURL,
		config.QueryLogEnvVar+"="+config.QueryLogOff, "RECALL_TOPIC_TX_LOG="+filepath.Join(artifactDir, name+"-tx.jsonl"),
		"STARTUP_PORT="+strconv.Itoa(port), "STARTUP_PREFIX="+filepath.Join(artifactDir, name),
		"RECALL_TEST_STARTUP_SQLITE_WASM="+os.Getenv("RECALL_TEST_STARTUP_SQLITE_WASM"))
	cmd.Env = append(cmd.Env, secretsEnv...)
	testkit.RequireSidecarEnv(t, cmd.Env)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	start := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 250 * time.Millisecond}
	readyErr := testkit.WaitPortOwned(cmd.Process.Pid, port, testkit.DefaultReadinessTimeout, func() bool {
		resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/mcp", port))
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return true
	})
	elapsed := time.Since(start)
	for _, procFile := range []string{"stat", "status", "schedstat"} {
		if data, err := os.ReadFile(fmt.Sprintf("/proc/%d/%s", cmd.Process.Pid, procFile)); err == nil {
			_ = os.WriteFile(filepath.Join(artifactDir, name+"-ready-"+procFile+".txt"), data, 0600)
		}
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var exitErr error
	select {
	case exitErr = <-done:
	case <-time.After(20 * time.Second):
		_ = cmd.Process.Kill()
		exitErr = <-done
	}
	rusage := cmd.ProcessState.SysUsage().(*syscall.Rusage)
	metric := map[string]any{"fixture": kind, "phase": phase, "seconds": elapsed.Seconds(), "ready": readyErr == nil,
		"start_utc": start.UTC().Format(time.RFC3339Nano),
		"pid":       cmd.Process.Pid, "log": logPath, "user_seconds": cmd.ProcessState.UserTime().Seconds(),
		"system_seconds": cmd.ProcessState.SystemTime().Seconds(), "maxrss_kib": rusage.Maxrss,
		"readiness_error": fmt.Sprint(readyErr), "exit_error": fmt.Sprint(exitErr), "gomaxprocs": runtime.GOMAXPROCS(0)}
	encoded, _ := json.Marshal(metric)
	t.Logf("STARTUP_METRIC %s", encoded)
	if readyErr != nil {
		t.Errorf("15-second real HTTP readiness: %v; evidence %s", readyErr, logPath)
	}
	if readyErr == nil && exitErr != nil {
		t.Errorf("serve exit: %v; evidence %s", exitErr, logPath)
	}
	if readyErr == nil {
		records, err := testkit.ReadTopicTxLog(filepath.Join(artifactDir, name+"-tx.jsonl"))
		if err != nil {
			t.Errorf("read startup Topic transactions: %v", err)
		} else if err := testkit.CheckTopicTxLimits(records); err != nil {
			t.Errorf("startup Topic transaction limits: %v", err)
		}
	}
	return elapsed, readyErr == nil && exitErr == nil
}

type startupTimestampWriter struct {
	mu        sync.Mutex
	routed    chan struct{}
	routeOnce sync.Once
}

func (w *startupTimestampWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, err := fmt.Fprintf(os.Stderr, "%s %s", time.Now().UTC().Format(time.RFC3339Nano), p)
	if w.routed != nil && strings.Contains(string(p), "startup routing:") {
		w.routeOnce.Do(func() { close(w.routed) })
	}
	return len(p), err
}

func TestServeStartupChild(t *testing.T) {
	if os.Getenv("STARTUP_CHILD") != "1" {
		return
	}
	// A local regression-sensitivity check may supply an older bundle. This
	// test-only override happens before the child's first SQLite connection;
	// the parent fixture builder and ordinary measurements keep the shipped one.
	if path := os.Getenv("RECALL_TEST_STARTUP_SQLITE_WASM"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		sqlite3.Binary = data
	}
	prefix := os.Getenv("STARTUP_PREFIX")
	if os.Getenv("STARTUP_PROFILE") == "1" {
		f, err := os.Create(prefix + "-cpu.pprof")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			t.Fatal(err)
		}
		defer pprof.StopCPUProfile()
	}
	// TestMain deliberately closes both endpoints in re-exec'd tests. Restore
	// this child's explicitly provided fake chunker, then enforce the pin.
	if err := os.Setenv(config.LLMEndpointEnvVar, os.Getenv("STARTUP_LLM")); err != nil {
		t.Fatal(err)
	}
	testkit.RequireSidecarEnv(t, os.Environ())
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		previous := time.Duration(0)
		for _, at := range []time.Duration{2 * time.Second, 8 * time.Second, 14 * time.Second} {
			select {
			case <-stop:
				return
			case <-time.After(at - previous):
			}
			previous = at
			f, err := os.Create(fmt.Sprintf("%s-stack-%ds.txt", prefix, at/time.Second))
			if err == nil {
				_ = pprof.Lookup("goroutine").WriteTo(f, 2)
				_ = f.Close()
			}
		}
	}()
	w := &startupTimestampWriter{routed: make(chan struct{})}
	go func() {
		select {
		case <-stop:
			return
		case <-w.routed:
		}
		previous := time.Duration(0)
		for _, at := range []time.Duration{250 * time.Millisecond, time.Second} {
			select {
			case <-stop:
				return
			case <-time.After(at - previous):
			}
			previous = at
			if _, err := os.Stat(prefix + "-ready-stat.txt"); err == nil {
				return
			}
			f, err := os.Create(fmt.Sprintf("%s-stack-routing-%dms.txt", prefix, at/time.Millisecond))
			if err == nil {
				_ = pprof.Lookup("goroutine").WriteTo(f, 2)
				_ = f.Close()
			}
		}
	}()
	fmt.Fprintf(w, "startup child entry pid=%d GOMAXPROCS=%d\n", os.Getpid(), runtime.GOMAXPROCS(0))
	if status, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(status), "\n") {
			if strings.HasPrefix(line, "Cpus_allowed_list:") {
				fmt.Fprintln(w, line)
			}
		}
	}
	root := newRootCmd(io.Discard, w)
	root.SetArgs([]string{"--state-dir", os.Getenv("STARTUP_STATE"), "serve", "--mcp-port", os.Getenv("STARTUP_PORT")})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestServeStartup_ScalesWithOwnerSchemaAndTopicCount guards the schema-load
// regression: the largest owners fixture once took about eight seconds to
// reach HTTP, versus 0.6 seconds for both one-owner controls. Compare on the
// same host with a broad multiplier and additive scheduling allowance, not a
// sub-second absolute deadline. The existing 15-second readiness limit is
// still enforced on every launch. This is an explicit performance regression;
// transaction hold times remain observational in the ordinary Topic tests.
// Serial: controlled comparative timing and fixture-cache ownership.
func TestServeStartup_ScalesWithOwnerSchemaAndTopicCount(t *testing.T) {
	llama := testkit.StartFakeLlamaServer(t)
	secrets := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	artifactDir := t.TempDir()
	if dir := os.Getenv("STARTUP_ARTIFACT_DIR"); dir != "" {
		artifactDir = dir
	}
	var control time.Duration
	for _, kind := range []string{"small", "list", "owners"} {
		files := startupFixture(t, kind)
		dir := t.TempDir()
		startupCopyFixture(t, files, dir)
		before := testkit.TopicEmbeddingSnapshot(t, dir)
		if before.CurrentModel != "" {
			t.Fatalf("%s fixture already records a Topic model: %+v", kind, before)
		}
		s, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		dataBefore := testkit.ReadTopicStartupDataSnapshot(t, s)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		elapsed, ok := startupStart(t, dir, artifactDir, kind, "pristine", llama.URL, secrets.Env)
		if !ok {
			return
		}
		if kind == "small" {
			control = elapsed
		} else if budget := 4*control + 3*time.Second; elapsed > budget {
			t.Errorf("%s startup grew to %s; small control %s, comparative budget %s", kind, elapsed, control, budget)
		}
		// The many-owner case also covers a steady restart. This is a
		// distinct start of the successful database, never a failure retry.
		if kind == "owners" {
			restarted, ok := startupStart(t, dir, artifactDir, kind, "restart", llama.URL, secrets.Env)
			if !ok {
				return
			}
			if budget := 4*control + 3*time.Second; restarted > budget {
				t.Errorf("%s restart grew to %s; small control %s, comparative budget %s", kind, restarted, control, budget)
			}
		}
		want := before
		want.CurrentModel = fake.ModelID
		got := testkit.TopicEmbeddingSnapshot(t, dir)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s model record after HTTP ready: %+v; want %+v", kind, got, want)
		}
		s, err = store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		// Workers may commit embedding outcomes asynchronously before readiness;
		// every business field and per-owner FTS row must remain exact.
		if after := testkit.ReadTopicStartupDataSnapshot(t, s); !reflect.DeepEqual(after, dataBefore) {
			t.Errorf("%s startup changed logical Topic data or per-owner indexes", kind)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func startupCopyFixture(t *testing.T, files []startupFile, dir string) {
	t.Helper()
	for _, f := range files {
		path := filepath.Join(dir, f.name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, f.data, f.mode); err != nil {
			t.Fatal(err)
		}
	}
}

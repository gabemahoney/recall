//go:build startupmeasure

package main

// Opt-in repeated measurements, kept out of ordinary test-suite runtime.
// Serial: fixture caching and controlled timing must not overlap samples.

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestServeStartupMeasure(t *testing.T) {
	artifactDir := os.Getenv("STARTUP_ARTIFACT_DIR")
	if artifactDir == "" {
		t.Fatal("STARTUP_ARTIFACT_DIR must name the owned local evidence directory")
	}
	kind := os.Getenv("STARTUP_FIXTURE")
	if kind == "" {
		kind = "owners"
	}
	if os.Getenv("RECALL_TEST_STARTUP_SQLITE_WASM") != "" {
		t.Fatal("measurements require the shipped SQLite bundle; clear RECALL_TEST_STARTUP_SQLITE_WASM")
	}
	if kind != "owners" && kind != "small" && kind != "list" {
		t.Fatalf("unknown fixture %q", kind)
	}
	files := startupFixture(t, kind)
	llama := testkit.StartFakeLlamaServer(t)
	secrets := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	dir := t.TempDir()
	startupCopyFixture(t, files, dir)
	// Both phases use the same real database. A failed pristine start never
	// retries: its restart is omitted because no steady record was established.
	for _, phase := range []string{"pristine", "restart"} {
		if _, ok := startupStart(t, dir, artifactDir, kind, phase, llama.URL, secrets.Env); !ok {
			break
		}
	}
}

// Isolate new-connection cost from work polling and write-lock contention.
// This diagnostic has no latency assertion and is excluded from the repeated
// serve samples. Every operation uses the production store implementation.
func TestServeSQLiteOpenMeasure(t *testing.T) {
	if os.Getenv("STARTUP_ARTIFACT_DIR") == "" {
		t.Fatal("STARTUP_ARTIFACT_DIR must name the owned local evidence directory")
	}
	kind := os.Getenv("STARTUP_FIXTURE")
	if kind == "" {
		kind = "owners"
	}
	files := startupFixture(t, kind)
	dir := t.TempDir()
	startupCopyFixture(t, files, dir)
	ctx := context.Background()
	start := time.Now()
	if _, err := store.InstanceDataNames(ctx, dir); err != nil {
		t.Fatal(err)
	}
	t.Logf("STARTUP_SQLITE fixture=%s operation=InstanceDataNames seconds=%.9f", kind, time.Since(start).Seconds())
	start = time.Now()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	t.Logf("STARTUP_SQLITE fixture=%s operation=Store.Open seconds=%.9f", kind, time.Since(start).Seconds())
	// Hold each connection so the next acquisition really creates another,
	// without any transaction or another writer holding the database lock.
	for i := range 3 {
		start = time.Now()
		conn, err := s.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		connectTime := time.Since(start)
		start = time.Now()
		if _, err := store.ReadTopicEmbeddingState(ctx, conn); err != nil {
			t.Fatal(err)
		}
		t.Logf("STARTUP_SQLITE fixture=%s connection=%d connect_seconds=%.9f singleton_read_seconds=%.9f stats=%+v", kind, i, connectTime.Seconds(), time.Since(start).Seconds(), s.DB().Stats())
	}
}

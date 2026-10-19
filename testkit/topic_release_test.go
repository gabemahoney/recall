//go:build release

package testkit

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
)

// b.afv: the fake first leg must use caller-owned state so a failed
// fake-to-real upgrade can retain its database after test cleanup.
// Both endpoints are closed and embedding is the in-process fake.
func TestStartReleaseFakeServe_CallerOwnedStateSurvivesCleanup(t *testing.T) {
	SetClosedSidecarEnv(t)
	dir := t.TempDir()
	seedCalls := 0
	if !t.Run("fake resident", func(t *testing.T) {
		h, err := StartReleaseFakeServe(t, ReleaseHarnessOptions{StateDir: dir, BeforeStart: func(tb testing.TB, got string) {
			seedCalls++
			if got != dir {
				tb.Fatalf("seeded state %q, want caller-owned %q", got, dir)
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		if h.StateDir != dir {
			t.Fatalf("serve state=%q, want caller-owned %q", h.StateDir, dir)
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
	}) {
		return
	}
	if seedCalls != 1 {
		t.Fatalf("BeforeStart calls=%d, want one", seedCalls)
	}
	if got := TopicCurrentModel(t, dir); got != UpgradeFakeModelIDAlpha {
		t.Fatalf("retained model=%q, want fake first-leg model %q", got, UpgradeFakeModelIDAlpha)
	}
}

func TestStartReleaseFakeServe_RefusesInvalidCallerOwnedState(t *testing.T) {
	SetClosedSidecarEnv(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(dir, "missing"), file} {
		if _, err := StartReleaseFakeServe(t, ReleaseHarnessOptions{StateDir: path}); err == nil {
			t.Fatalf("invalid caller-owned state %q accepted", path)
		}
	}
}

// Pure fixture checks: no backend, process, large seed or measurement run.
func TestTopicReleaseAliasRankingFixture(t *testing.T) {
	f := TopicReleaseAliasRanking()
	keys := []string{f.Into, f.From, f.Alias, f.FromAlias, f.Control}
	if len(f.Into)+len(f.From)+len(f.Alias)+len(f.FromAlias) > TopicReleaseKeyBytes {
		t.Fatal("merged key document too large")
	}
	for _, values := range [][]string{f.IntoValues, f.FromValues, f.Controls} {
		if len(values) != TopicReleaseRankingCount {
			t.Fatalf("ranking population=%d", len(values))
		}
		seen := map[string]bool{}
		for _, value := range values {
			if len(value) > TopicReleaseValueBytes || seen[value] {
				t.Fatal("value exceeds size or repeats")
			}
			seen[value] = true
			for _, key := range keys {
				for _, word := range strings.Fields(strings.ToLower(key)) {
					for _, part := range strings.Fields(strings.ToLower(value)) {
						if strings.Trim(part, ".,") == word {
							t.Fatalf("key word %q leaked into values", word)
						}
					}
				}
			}
		}
	}
	zero := int64(0)
	rows := []core.TopicSearchRow{}
	for _, v := range f.IntoValues {
		rows = append(rows, core.TopicSearchRow{Value: v, DisplayKey: f.Into, Score: 1})
	}
	rows = append(rows, core.TopicSearchRow{Value: f.Controls[0], DisplayKey: f.Control, Score: 0})
	result := &core.TopicSearchResult{Results: rows, NotYetSearchable: &zero}
	if err := CheckTopicReleaseRanking(result, f.Into, f.IntoValues); err != nil {
		t.Fatal(err)
	}
	result.Results[0], result.Results[len(f.IntoValues)] = result.Results[len(f.IntoValues)], result.Results[0]
	if err := CheckTopicReleaseRanking(result, f.Into, f.IntoValues); err == nil || !strings.Contains(err.Error(), "rank=0") || !strings.Contains(err.Error(), "score=") {
		t.Fatalf("ranking failure lost positions/scores: %v", err)
	}
}

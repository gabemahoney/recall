package testkit

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
)

func TestTopicQueryStreamDrainBoundary(t *testing.T) {
	active := TopicQueryWork{Awaiting: 1, Messages: 1}
	for _, tc := range []struct {
		name               string
		samples            []TopicQueryWork
		queries, qualified int
		wantOverlap        bool
	}{
		{"both modes then terminal straddler", []TopicQueryWork{active, active, active, active, active, {}}, 3, 2, true},
		{"all searches wait until drain", []TopicQueryWork{active, {}}, 1, 0, false},
		{"drain between modes stops hybrid", []TopicQueryWork{active, active, {}}, 1, 1, false},
		{"already drained submits nothing", []TopicQueryWork{{}}, 0, 0, false},
		{"message drain also stops", []TopicQueryWork{active, {Awaiting: 1}}, 1, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			samples, calls := 0, 0
			r, err := ObserveTopicQueries(context.Background(), func(context.Context) (TopicQueryWork, error) {
				if samples >= len(tc.samples) {
					return TopicQueryWork{}, fmt.Errorf("submitted after observed drain")
				}
				w := tc.samples[samples]
				samples++
				return w, nil
			}, func(_ context.Context, mode string) error {
				modes := []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid}
				if mode != modes[calls%len(modes)] {
					return fmt.Errorf("wrong mode %s", mode)
				}
				calls++
				return nil
			})
			end := time.Now()
			if err != nil || calls != tc.queries || len(r.Queries) != tc.queries || r.Drained.IsZero() {
				t.Fatalf("calls=%d result=%+v err=%v", calls, r, err)
			}
			qualified := 0
			for _, q := range r.Queries {
				if q.Qualified() {
					qualified++
				}
			}
			if qualified != tc.qualified {
				t.Fatalf("qualified=%d want=%d", qualified, tc.qualified)
			}
			rec := GateRecord{Stretches: []GateStretch{{Start: start, End: end}}}
			if err := CheckTopicQueryOverlap(r, rec, start, end); (err == nil) != tc.wantOverlap {
				t.Fatalf("overlap err=%v want=%t", err, tc.wantOverlap)
			}
			if tc.wantOverlap {
				if err := CheckTopicQueryOverlap(r, GateRecord{}, start, end); err == nil {
					t.Fatal("queued rows without actual producer activity accepted")
				}
				if err := CheckTopicQueryOverlap(r, rec, end, end); err == nil {
					t.Fatal("queries outside freshness interval accepted")
				}
			}
		})
	}
}

func TestTopicQueryStreamErrorsAndCancellation(t *testing.T) {
	want := errors.New("probe failed")
	for _, where := range []string{"before", "query", "after"} {
		t.Run(where, func(t *testing.T) {
			calls := 0
			_, err := ObserveTopicQueries(context.Background(), func(context.Context) (TopicQueryWork, error) {
				calls++
				if where == "before" || where == "after" && calls == 2 {
					return TopicQueryWork{}, want
				}
				return TopicQueryWork{Awaiting: 1, Messages: 1}, nil
			}, func(context.Context, string) error {
				if where == "query" {
					return want
				}
				return nil
			})
			if !errors.Is(err, want) {
				t.Fatalf("lost error: %v", err)
			}
		})
	}
	t.Run("cancel and join blocked probe", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		entered, done := make(chan struct{}), make(chan error, 1)
		go func() {
			_, err := ObserveTopicQueries(ctx, func(context.Context) (TopicQueryWork, error) { return TopicQueryWork{Awaiting: 1, Messages: 1}, nil }, func(ctx context.Context, _ string) error { close(entered); <-ctx.Done(); return ctx.Err() })
			done <- err
		}()
		select {
		case <-entered:
		case <-time.After(ProbeBackstopTimeout):
			t.Fatal("probe did not start")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("lost cancellation: %v", err)
			}
		case <-time.After(ProbeBackstopTimeout):
			t.Fatal("probe did not join")
		}
	})
}

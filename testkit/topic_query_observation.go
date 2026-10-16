package testkit

import (
	"context"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/core"
)

// TopicQueryWork is a public awaiting count and a message-queue observation.
// Positive samples on both sides of a completed query establish that awaiting
// work had not drained. The gate record separately proves actual message work.
type TopicQueryWork struct {
	Awaiting, Messages int64
}

func (w TopicQueryWork) Active() bool { return w.Awaiting > 0 && w.Messages > 0 }

type TopicQueryObservation struct {
	Mode              string
	Started, Returned time.Time
	Before, After     TopicQueryWork
}

func (o TopicQueryObservation) Qualified() bool { return o.Before.Active() && o.After.Active() }

type TopicQueryStreamResult struct {
	Queries   []TopicQueryObservation
	Drained   time.Time
	Remaining TopicQueryWork
}

// ObserveTopicQueries stops submissions at the first observed drain, including
// between modes. A final straddling request remains in the record, unqualified;
// it is not itself a product failure. All callbacks return errors, never Fatal.
func ObserveTopicQueries(ctx context.Context, sample func(context.Context) (TopicQueryWork, error), query func(context.Context, string) error) (TopicQueryStreamResult, error) {
	var result TopicQueryStreamResult
	for {
		for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			before, err := sample(ctx)
			if err != nil {
				return result, fmt.Errorf("before %s: %w", mode, err)
			}
			if !before.Active() {
				result.Drained, result.Remaining = time.Now(), before
				return result, nil
			}
			o := TopicQueryObservation{Mode: mode, Before: before, Started: time.Now()}
			if err := query(ctx, mode); err != nil {
				return result, fmt.Errorf("%s query: %w", mode, err)
			}
			o.Returned = time.Now()
			o.After, err = sample(ctx)
			if err != nil {
				return result, fmt.Errorf("after %s: %w", mode, err)
			}
			result.Queries = append(result.Queries, o)
			if !o.After.Active() {
				result.Drained, result.Remaining = time.Now(), o.After
				return result, nil
			}
		}
	}
}

// CheckTopicQueryOverlap requires both modes to finish while both workloads
// are positively observed active, inside the requested interval. Queued rows
// alone do not qualify: message producers must actually be waiting at return.
func CheckTopicQueryOverlap(result TopicQueryStreamResult, rec GateRecord, start, end time.Time) error {
	qualified := map[string]int{}
	for _, o := range result.Queries {
		if o.Qualified() && !o.Started.Before(start) && !o.Returned.After(end) && len(gateMessageWorkAt(rec, o.Returned)) > 0 {
			qualified[o.Mode]++
		}
	}
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		if qualified[mode] == 0 {
			return fmt.Errorf("no qualified %s completion during awaiting and actual message work in %s..%s (%d observations)", mode, gateTime(start), gateTime(end), len(result.Queries))
		}
	}
	return nil
}

//go:build release

package testkit

// Scope: SR-16.2's independent message-log writer. Release-only measurement
// support; see docs/architecture/topics.md and the testkit package comment.
// Whole InsertQueryLog call duration is an upper bound on lock wait, never
// a latency pass condition. The release test proves its writes by row counts.

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
)

// Probe cadence and distinctive, host-neutral message row placeholders.
const (
	TopicLockProbePeriod   = 20 * time.Millisecond
	TopicLockProbeText     = "Example independent Topic write-lock probe"
	TopicLockMessageText   = "Example message search during Topic writes"
	TopicLockMessageIntent = "Example Topic write-lock availability check"
)

func init() {
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, TopicLockProbeText, TopicLockMessageText, TopicLockMessageIntent)
}

// TopicLockProbeResult reports every completed call, including failures. Errors
// contain only classes, never row text. Percentiles include failed attempts.
type TopicLockProbeResult struct {
	Attempted, Succeeded, Failed int
	P50, P95, P99, Max           time.Duration
	Failures                     []string
	waits                        []time.Duration
}

// Summary is a single paragraph suitable for the release ticket's evidence.
func (r TopicLockProbeResult) Summary() string {
	return fmt.Sprintf("probe attempted=%d succeeded=%d failed=%d whole-call wait upper bound p50=%s p95=%s p99=%s max=%s error-classes=%v", r.Attempted, r.Succeeded, r.Failed, r.P50, r.P95, r.P99, r.Max, r.Failures)
}

// TopicLockProbe owns its independent store handle and joined worker. Stop is
// idempotent and permits an in-flight write to finish before closing the store.
type TopicLockProbe struct {
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
	result TopicLockProbeResult
}

// StartTopicLockProbe accepts only a directory owned by NewTopicPerfDataset.
// It never resolves a deployment default or constructs a DSN. Each call starts
// at most once per period; an overrun starts the next immediately, without
// replaying missed ticks. Cancellation stops scheduling, not an in-flight call.
func StartTopicLockProbe(ctx context.Context, d *TopicPerfDataset) (*TopicLockProbe, error) {
	if d == nil {
		return nil, errors.New("Topic lock probe requires an owned test dataset")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.owned || d.Dir != d.ownedDir || d.StateDir != filepath.Join(d.ownedDir, "state") {
		return nil, errors.New("Topic lock probe requires an owned test dataset")
	}
	if err := d.Context.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Lstat(d.StateDir)
	if err != nil || !info.IsDir() {
		return nil, errors.New("Topic lock probe requires its existing test state directory")
	}
	s, err := store.Open(d.StateDir)
	if err != nil {
		return nil, err
	}
	work, cancel := context.WithCancel(ctx)
	p := &TopicLockProbe{cancel: cancel, done: make(chan struct{})}
	d.stopWork = append(d.stopWork, func() { p.Stop() })
	go func() {
		defer close(p.done)
		defer func() {
			if err := s.Close(); err != nil {
				p.result.Failures = append(p.result.Failures, "close")
			}
		}()
		var waits []time.Duration
		for work.Err() == nil {
			call, stop := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
			row := store.QueryLogRecord{RequestID: topicLockRequestID(), Timestamp: time.Now().Unix(), Surface: string(core.SurfaceDirect), Text: TopicLockProbeText, Mode: core.TopicSearchModeLexical, K: TopicPerfOneValue}
			start := time.Now()
			err := s.InsertQueryLog(call, row, nil)
			elapsed := time.Since(start)
			stop()
			waits = append(waits, elapsed)
			p.result.Attempted++
			if err == nil {
				p.result.Succeeded++
			} else {
				p.result.Failed++
				class := "store-write"
				if errors.Is(err, context.DeadlineExceeded) {
					class = "deadline"
				}
				if errors.Is(err, context.Canceled) {
					class = "cancelled"
				}
				p.result.Failures = append(p.result.Failures, class)
			}
			if delay := TopicLockProbePeriod - time.Since(start); delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-work.Done():
					timer.Stop()
				case <-timer.C:
				}
			}
		}
		slices.Sort(waits)
		p.result.waits = waits
		if len(waits) != 0 {
			p.result.P50, p.result.P95, p.result.P99, p.result.Max = topicLockPercentile(waits, 50), topicLockPercentile(waits, 95), topicLockPercentile(waits, 99), waits[len(waits)-1]
		}
	}()
	return p, nil
}

// StartCLI registers the one killable staged CLI atomically with directory
// ownership. Every child gets the shared transaction file; interrupt cleanup
// kills and joins it before removing that exact directory.
func (d *TopicLockDataset) StartCLI(tb testing.TB, h *ServeHarness, req TopicRequest, caller SurfaceCaller, env []string) *TopicCLIProc {
	tb.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.Context.Err(); err != nil {
		tb.Fatal(err)
	}
	if h == nil || h.StateDir != d.StateDir {
		tb.Fatal("Topic lock CLI requires its owned serve")
	}
	env = append(slices.Clone(env), store.TopicTxLogEnvVar+"="+d.TxPath, embedgate.EnvLog+"=")
	p := StartTopicCLI(d.Context, tb, h, req, caller, env)
	d.stopWork = append(d.stopWork, func() {
		select {
		case <-p.done:
			return
		default:
		}
		_ = p.cmd.Process.Kill()
		<-p.done
	})
	return p
}

// MergeTopicLockProbeResults combines actual call samples, rather than taking
// percentiles of window percentiles, for the run's one final ticket summary.
func MergeTopicLockProbeResults(results ...TopicLockProbeResult) TopicLockProbeResult {
	var out TopicLockProbeResult
	for _, r := range results {
		out.Attempted += r.Attempted
		out.Succeeded += r.Succeeded
		out.Failed += r.Failed
		out.Failures = append(out.Failures, r.Failures...)
		out.waits = append(out.waits, r.waits...)
	}
	slices.Sort(out.waits)
	if len(out.waits) > 0 {
		out.P50 = topicLockPercentile(out.waits, 50)
		out.P95 = topicLockPercentile(out.waits, 95)
		out.P99 = topicLockPercentile(out.waits, 99)
		out.Max = out.waits[len(out.waits)-1]
	}
	return out
}

func topicLockPercentile(sorted []time.Duration, n int) time.Duration {
	return sorted[(len(sorted)*n+99)/100-1]
}

func topicLockRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// Stop joins the last write and store close before returning the final report.
func (p *TopicLockProbe) Stop() TopicLockProbeResult {
	p.once.Do(p.cancel)
	<-p.done
	return p.result
}

// TopicLockMessageQuery makes one fresh message-only MCP query on an already
// initialized session and requires a successful logged response with request ID.
func TopicLockMessageQuery(ctx context.Context, session *MCPCallerSession) error {
	call, err := session.CallQuery(ctx, SurfaceRequest{Text: TopicLockMessageText, Intent: TopicLockMessageIntent, Mode: core.TopicSearchModeLexical})
	if err != nil {
		return err
	}
	if call.IsError {
		return errors.New("Topic lock message query refused")
	}
	var page core.Page
	if err := json.Unmarshal([]byte(mcpTextOf(call)), &page); err != nil {
		return err
	}
	if page.RequestID == nil || !WellFormedRequestID(*page.RequestID) {
		return errors.New("Topic lock message query omitted request ID")
	}
	return nil
}

// TopicLockRecordCursor observes bounded live progress without reading or
// retaining a full transaction record file. Only complete newly appended lines
// are decoded, then discarded after their counters are updated. Final checks
// still read the full deterministic record only after joined shutdown.
type TopicLockRecordCursor struct {
	file             *os.File
	reader           *bufio.Reader
	partial          []byte
	discard          bool
	StagedValues     int64
	Renewals, Sweeps int
}

// NewTopicLockRecordCursor checkpoints the owned shared file before a killed
// CLI starts. An in-flight older partial line is ignored, never mis-decoded.
func NewTopicLockRecordCursor(d *TopicLockDataset) (*TopicLockRecordCursor, error) {
	if d == nil || !d.owned || d.Dir != d.ownedDir || d.TxPath != filepath.Join(d.ownedDir, "topic-lock-transactions.log") {
		return nil, errors.New("Topic lock cursor requires owned transaction file")
	}
	f, err := os.Open(d.TxPath)
	if err != nil {
		return nil, err
	}
	end, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		f.Close()
		return nil, err
	}
	c := &TopicLockRecordCursor{file: f, reader: bufio.NewReader(f)}
	if end > 0 {
		var last [1]byte
		if _, err := f.ReadAt(last[:], end-1); err != nil {
			f.Close()
			return nil, err
		}
		c.discard = last[0] != '\n'
	}
	return c, nil
}

// Poll updates progress counters from complete new lines. Partial trailing
// writes remain buffered until the next observation, not treated as failures.
func (c *TopicLockRecordCursor) Poll() error {
	for {
		line, err := c.reader.ReadBytes('\n')
		c.partial = append(c.partial, line...)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		line, c.partial = c.partial, nil
		if c.discard {
			c.discard = false
			continue
		}
		var rec store.TopicTxStats
		if err := json.Unmarshal(line, &rec); err != nil {
			return err
		}
		if !rec.Committed {
			continue
		}
		if rec.Kind == store.TopicTxStaging {
			for _, st := range rec.Statements {
				if st.Table == store.TopicTableValues && st.Kind == store.TopicStmtInsert {
					c.StagedValues += st.Rows
				}
			}
		}
		if rec.Kind == store.TopicTxRenewal {
			c.Renewals++
		}
		if rec.Kind == store.TopicTxLeaseSweep {
			for _, st := range rec.Statements {
				if st.Rows > 0 && st.Table == store.TopicTableBookkeeping && (st.Bookkeeping == store.TopicBookLease || st.Bookkeeping == store.TopicBookStage) {
					c.Sweeps++
					break
				}
			}
		}
	}
}

// Close releases the cursor; it neither writes nor removes its transaction file.
func (c *TopicLockRecordCursor) Close() error { return c.file.Close() }

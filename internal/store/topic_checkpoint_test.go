package store

// Scope: b.b1p's worker checkpoint boundary, restored connection state on
// transaction exits, and observer reentry with a one-connection pool. The
// controlled VFS blocks real checkpoint sync, without a latency assertion or
// changes to the shipped SQLite runtime. Topic business operations and their
// row budgets remain covered by topics_test.go's recorded public writes.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3/vfs"
)

func checkpointContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func checkpointThreshold(ctx context.Context, db *sql.DB) (int, error) {
	var threshold int
	err := db.QueryRowContext(ctx, `PRAGMA wal_autocheckpoint`).Scan(&threshold)
	return threshold, err
}

func TestTopicWorkerCheckpoint_RestoresConnectionOnEveryExit(t *testing.T) {
	refused := errors.New("checkpoint test rollback")
	for _, tc := range []struct {
		name      string
		kind      TopicTxKind
		threshold int
	}{
		{"commit", TopicTxWorker, 37},
		{"rollback", TopicTxWorker, 37},
		{"early", TopicTxWorker, 37},
		{"cancel", TopicTxWorker, 37},
		{"panic", TopicTxWorker, 37},
		{"disabled", TopicTxWorker, 0},
		{"foreground", TopicTxSeeding, 37},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openBootstrapStoreA6(t)
			s.DB().SetMaxOpenConns(1)
			ctx := checkpointContext(t)
			stderr := checkpointStderr(t)
			if _, err := s.DB().ExecContext(ctx, fmt.Sprintf(`PRAGMA wal_autocheckpoint=%d`, tc.threshold)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.DB().ExecContext(ctx, `CREATE TABLE checkpoint_probe(n INTEGER)`); err != nil {
				t.Fatal(err)
			}
			// The observer must be able to borrow the sole connection, after
			// both transaction completion and checkpoint-policy restoration.
			var observed []TopicTxStats
			var observerErr error
			s.SetTopicTxObserver(func(r TopicTxStats) {
				observed = append(observed, r)
				threshold, err := checkpointThreshold(ctx, s.DB())
				if err != nil {
					observerErr = err
				} else if threshold != tc.threshold && !(tc.name == "cancel" && threshold == 1000) {
					observerErr = fmt.Errorf("observer checkpoint threshold %d, want %d", threshold, tc.threshold)
				}
			})
			attemptCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			var insideThreshold int
			body := func(tx *topicTx) error {
				if err := tx.tx.QueryRowContext(attemptCtx, `PRAGMA wal_autocheckpoint`).Scan(&insideThreshold); err != nil {
					return err
				}
				if _, err := tx.tx.ExecContext(attemptCtx, `INSERT INTO checkpoint_probe VALUES (1)`); err != nil {
					return err
				}
				switch tc.name {
				case "rollback":
					return refused
				case "cancel":
					cancel()
					return context.Canceled
				case "panic":
					panic(refused)
				}
				return nil
			}
			var gate func(*topicTx) (bool, error)
			if tc.name == "early" {
				gate = func(tx *topicTx) (bool, error) { return true, body(tx) }
			}
			var stats TopicTxStats
			var early bool
			var err error
			var recovered any
			func() {
				defer func() { recovered = recover() }()
				stats, early, err = s.runTopicAttempt(attemptCtx, tc.kind, gate, body)
			}()
			wantInside := 0
			if tc.kind != TopicTxWorker {
				wantInside = tc.threshold
			}
			if insideThreshold != wantInside {
				t.Errorf("threshold inside transaction %d, want %d", insideThreshold, wantInside)
			}
			wantCommit := tc.name == "commit" || tc.name == "disabled" || tc.name == "foreground"
			switch tc.name {
			case "rollback":
				if !errors.Is(err, refused) {
					t.Errorf("rollback error %v, want refusal", err)
				}
			case "cancel":
				if !errors.Is(err, context.Canceled) {
					t.Errorf("cancel error %v, want context.Canceled", err)
				}
			case "panic":
				if recovered != refused {
					t.Errorf("recovered %v, want body panic", recovered)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc.name != "panic" {
				if recovered != nil || stats.Committed != wantCommit || early != (tc.name == "early") {
					t.Errorf("transaction committed=%v early=%v panic=%v", stats.Committed, early, recovered)
				}
				if len(observed) != 1 || !reflect.DeepEqual(observed[0], stats) {
					t.Errorf("observer received %d records, want the returned transaction", len(observed))
				}
			} else if len(observed) != 0 {
				t.Errorf("panic published %d unfinished transaction records", len(observed))
			}
			if observerErr != nil {
				t.Errorf("observer could not reenter the one-connection store: %v", observerErr)
			}
			threshold, err := checkpointThreshold(ctx, s.DB())
			if err != nil {
				t.Fatal(err)
			}
			// database/sql may discard a canceled transaction's connection.
			// A new connection has the driver's default; a surviving one must
			// retain the caller's threshold. Neither may retain the worker hook.
			if threshold != tc.threshold && !(tc.name == "cancel" && threshold == 1000) {
				t.Errorf("checkpoint threshold after exit %d, want %d", threshold, tc.threshold)
			}
			var rows int
			if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM checkpoint_probe`).Scan(&rows); err != nil {
				t.Fatal(err)
			}
			if rows != boolIntCheckpoint(wantCommit) {
				t.Errorf("persisted rows %d, committed=%v", rows, wantCommit)
			}
			if out := stderr(); out != "" {
				t.Errorf("ordinary %s exit emitted a maintenance warning", tc.name)
			}
		})
	}
}

func boolIntCheckpoint(v bool) int {
	if v {
		return 1
	}
	return 0
}

type checkpointBlockingVFS struct {
	vfs.VFS
	armed   atomic.Bool
	entered chan time.Time
	release chan struct{}
	fail    error
}

func (v *checkpointBlockingVFS) OpenFilename(name *vfs.Filename, flags vfs.OpenFlag) (vfs.File, vfs.OpenFlag, error) {
	f, out, err := v.VFS.(vfs.VFSFilename).OpenFilename(name, flags)
	if err != nil || flags&vfs.OPEN_MAIN_DB == 0 {
		return f, out, err
	}
	return &checkpointBlockingFile{File: f, control: v}, out, nil
}

type checkpointBlockingFile struct {
	vfs.File
	control *checkpointBlockingVFS
}

func (f *checkpointBlockingFile) Unwrap() vfs.File { return f.File }

func (f *checkpointBlockingFile) SharedMemory() vfs.SharedMemory {
	return f.File.(vfs.FileSharedMemory).SharedMemory()
}

func (f *checkpointBlockingFile) Sync(flags vfs.SyncFlag) error {
	if f.control.armed.CompareAndSwap(true, false) {
		f.control.entered <- time.Now()
		<-f.control.release
		if f.control.fail != nil {
			return f.control.fail
		}
	}
	return f.File.Sync(flags)
}

func openCheckpointStore(t *testing.T, control *checkpointBlockingVFS) *Store {
	t.Helper()
	name := t.Name()
	vfs.Register(name, control)
	t.Cleanup(func() { vfs.Unregister(name) })
	q := url.Values{"vfs": {name}, "_txlock": {"immediate"}, "_pragma": {
		fmt.Sprintf("busy_timeout(%d)", BusyTimeout.Milliseconds()),
		"journal_mode(WAL)", "foreign_keys(ON)", "synchronous(NORMAL)", "wal_autocheckpoint(0)",
	}}
	path := filepath.Join(t.TempDir(), "checkpoint.db")
	db, err := sql.Open(DriverName, "file:"+path+"?"+q.Encode())
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{db: db, dbPath: path}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestTopicWorkerCheckpoint_SyncFollowsRecordedHoldAndAllowsAnotherWriter(t *testing.T) {
	ctx := checkpointContext(t)
	control := &checkpointBlockingVFS{VFS: vfs.Find(""), entered: make(chan time.Time, 1), release: make(chan struct{})}
	s := openCheckpointStore(t, control)
	db := s.DB()
	var unblock sync.Once
	release := func() { unblock.Do(func() { close(control.release) }) }
	t.Cleanup(release)
	if _, err := db.ExecContext(ctx, `CREATE TABLE checkpoint_probe(n INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	// Reserve an independent writer before the worker pins its connection.
	writer, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := db.ExecContext(ctx, `PRAGMA wal_autocheckpoint=1`); err != nil {
		t.Fatal(err)
	}
	control.armed.Store(true)
	type result struct {
		stats TopicTxStats
		err   error
	}
	done := make(chan result, 1)
	observed := make(chan TopicTxStats, 1)
	s.SetTopicTxObserver(func(r TopicTxStats) { observed <- r })
	go func() {
		stats, _, err := s.runTopicAttempt(ctx, TopicTxWorker, nil, func(tx *topicTx) error {
			_, err := tx.tx.ExecContext(ctx, `INSERT INTO checkpoint_probe VALUES (1)`)
			return err
		})
		done <- result{stats, err}
	}()
	var syncAt time.Time
	select {
	case syncAt = <-control.entered:
	case r := <-done:
		t.Fatalf("worker returned before checkpoint sync: %+v", r)
	case <-ctx.Done():
		t.Fatal("waiting for checkpoint sync: ", ctx.Err())
	}
	// Sync remains blocked throughout this independently committed write.
	// This asserts writer availability, not a time allowance for fsync.
	if _, err := writer.ExecContext(ctx, `INSERT INTO checkpoint_probe VALUES (2)`); err != nil {
		t.Fatalf("writer while checkpoint sync is blocked: %v", err)
	}
	var got TopicTxStats
	var received bool
	select {
	case got = <-observed:
		received = true
		t.Error("observer ran before checkpoint cleanup released the connection")
	default:
	}
	release()
	var r result
	select {
	case r = <-done:
	case <-ctx.Done():
		t.Fatal("waiting for worker cleanup: ", ctx.Err())
	}
	if r.err != nil || !r.stats.Committed {
		t.Fatalf("worker result %+v: %v", r.stats, r.err)
	}
	if r.stats.Ended.After(syncAt) || r.stats.LockHold > r.stats.Ended.Sub(r.stats.Began) {
		t.Errorf("checkpoint sync counted in worker hold: began=%v ended=%v hold=%v sync=%v", r.stats.Began, r.stats.Ended, r.stats.LockHold, syncAt)
	}
	if !received {
		select {
		case got = <-observed:
		case <-ctx.Done():
			t.Fatal("waiting for worker observer: ", ctx.Err())
		}
	}
	if got.LockHold != r.stats.LockHold || !got.Ended.Equal(r.stats.Ended) {
		t.Error("observer record differs from returned transaction")
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM checkpoint_probe`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("persisted rows %d, want both committed writers: %v", count, err)
	}
}

// These tests stay serial because they capture process-wide os.Stderr.
func checkpointStderr(t *testing.T) func() string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = f
	t.Cleanup(func() { os.Stderr = old; _ = f.Close() })
	return func() string {
		out, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}
}

// OpenCheckpointFailureTestStore exposes only the controlled storage boundary
// needed by the external Topic business regression. No failure is armed while
// the caller migrates and seeds the shared fixtures.
func OpenCheckpointFailureTestStore(t *testing.T, failure error) (*Store, <-chan time.Time, func()) {
	t.Helper()
	control := &checkpointBlockingVFS{
		VFS: vfs.Find(""), entered: make(chan time.Time, 1), release: make(chan struct{}), fail: failure,
	}
	close(control.release)
	s := openCheckpointStore(t, control)
	s.DB().SetMaxOpenConns(1)
	return s, control.entered, func() { control.armed.Store(true) }
}

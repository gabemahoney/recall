package supervise

// Size-capped, rotated logs within one total budget (SR-16.2).
//
// # Budget
//
// Every recall-supervised log writer — the respawn loop, the supervisor
// and each child (serve; the embedder and chunker sidecars arrive later)
// — keeps at most LogFilesPerWriter files of at most LogFileCap bytes:
// the live file <log_dir>/<writer>.log and the rotated generations
// <writer>.log.1 (newest) to <writer>.log.<LogFilesPerWriter-1> (oldest).
//
//	LogFileCap x LogFilesPerWriter x len(LogWriters()) = 4 MB x 4 x 5 = 80 MB
//
// which leaves LogBudgetTotal - 80 MB = 20 MB of headroom inside the
// 100 MB total for the one place a file can briefly pass its cap: a
// child's live log between two enforcement passes (below).
//
// # Two rotation modes
//
//   - RotatingWriter is an in-process io.Writer (the supervisor's own
//     log). It rotates before a write would pass the cap, so its files
//     never exceed LogFileCap.
//   - A child writes its stdout and stderr straight to its live log file
//     (OpenChildLog: an O_APPEND descriptor the child inherits), not
//     through a pipe, so the child keeps running and logging when the
//     supervisor dies and a relaunched supervisor adopts it. The
//     supervisor enforces the child's cap every LogCheckInterval with
//     EnforceLogCap: when the live file has passed the cap, its newest
//     LogFileCap bytes become generation 1 and the live file is truncated
//     (copy-truncate; the child's O_APPEND writes continue at the new
//     end).
//
// Caps are injectable for tests through RotationLimits in the Go API
// only; there is no config key and no environment variable. Log write
// failures are reported (to the supervisor log, or for the supervisor
// log itself to the supervisor's stderr) and never stop supervision or
// block a child: a write that cannot land is dropped.

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// logMegabyte is the decimal megabyte the budget is stated in.
const logMegabyte = 1000 * 1000

// Log budget constants.
const (
	// LogBudgetTotal is the most bytes all recall-supervised logs may
	// hold together.
	LogBudgetTotal int64 = 100 * logMegabyte

	// LogFileCap is the most bytes one log file holds.
	LogFileCap int64 = 4 * logMegabyte

	// LogFilesPerWriter is how many files one writer keeps: the live
	// file plus LogFilesPerWriter-1 rotated generations.
	LogFilesPerWriter = 4

	// LogWriterBudget is one writer's share: LogFileCap x
	// LogFilesPerWriter.
	LogWriterBudget = LogFileCap * LogFilesPerWriter

	// LogCheckInterval is how often the supervisor enforces its
	// children's log caps.
	LogCheckInterval = time.Second
)

// Log writer names. A writer's live file is <name>.log in log_dir.
const (
	LogWriterLoop       = "loop"
	LogWriterSupervisor = "supervisor"
	LogWriterServe      = ChildServe
	LogWriterEmbedder   = "embedder"
	LogWriterChunker    = "chunker"
)

// LogWriters returns every writer the budget covers, including those a
// later Epic adds (the embedder and chunker sidecars).
func LogWriters() []string {
	return []string{LogWriterLoop, LogWriterSupervisor, LogWriterServe, LogWriterEmbedder, LogWriterChunker}
}

// LogFileName returns writer's live log file name: <writer>.log.
func LogFileName(writer string) string { return writer + ".log" }

// RotatedLogPath returns generation gen (1 = newest) of the live log at
// path: <path>.<gen>.
func RotatedLogPath(path string, gen int) string { return path + "." + strconv.Itoa(gen) }

// logFilePerm and logDirPerm are the modes of log files and log_dir.
const (
	logFilePerm os.FileMode = 0o644
	logDirPerm  os.FileMode = 0o755
)

// RotationLimits sets a writer's per-file cap and file count.
type RotationLimits struct {
	// FileCap is the most bytes one file holds; must be positive.
	FileCap int64

	// Files is how many files the writer keeps, the live one included;
	// at least 1.
	Files int
}

// DefaultRotationLimits are the production limits.
var DefaultRotationLimits = RotationLimits{FileCap: LogFileCap, Files: LogFilesPerWriter}

// orDefault returns l, or DefaultRotationLimits when l is incomplete.
func (l RotationLimits) orDefault() RotationLimits {
	if l.FileCap <= 0 || l.Files < 1 {
		return DefaultRotationLimits
	}
	return l
}

// RotatingWriter is a size-capped, rotated log file. Write never fails:
// data that cannot be written is dropped and the failure is passed to the
// writer's error callback (once per run of consecutive failures). Safe
// for concurrent use.
type RotatingWriter struct {
	path    string
	limits  RotationLimits
	onError func(error)

	mu      sync.Mutex
	f       *os.File
	size    int64
	failing bool
}

// NewRotatingWriter returns a writer appending to path under limits
// (incomplete limits mean DefaultRotationLimits). onError, when non-nil,
// receives write and rotation failures. The file and its directory are
// created on first write.
func NewRotatingWriter(path string, limits RotationLimits, onError func(error)) *RotatingWriter {
	return &RotatingWriter{path: path, limits: limits.orDefault(), onError: onError}
}

// Write appends p, rotating first whenever the live file would pass its
// cap; a p longer than the cap spans several files. It always reports
// len(p) written.
func (w *RotatingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	rest := p
	for len(rest) > 0 {
		if err := w.ensureOpen(); err != nil {
			w.report(err)
			return len(p), nil
		}
		room := w.limits.FileCap - w.size
		if room <= 0 {
			if err := w.rotate(); err != nil {
				w.report(err)
				return len(p), nil
			}
			continue
		}
		chunk := rest
		if int64(len(chunk)) > room {
			chunk = chunk[:room]
		}
		n, err := w.f.Write(chunk)
		w.size += int64(n)
		if err != nil {
			w.report(fmt.Errorf("write log %s: %w", w.path, err))
			return len(p), nil
		}
		rest = rest[n:]
	}
	w.failing = false
	return len(p), nil
}

// Close closes the live file.
func (w *RotatingWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// ensureOpen opens the live file when it is not open.
func (w *RotatingWriter) ensureOpen() error {
	if w.f != nil {
		return nil
	}
	f, err := openAppend(w.path)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat log %s: %w", w.path, err)
	}
	w.f, w.size = f, info.Size()
	return nil
}

// rotate shifts the generations and starts an empty live file.
func (w *RotatingWriter) rotate() error {
	_ = w.f.Close() // the file is being rotated away; a close error loses nothing further
	w.f = nil
	if err := shiftGenerations(w.path, w.limits.Files); err != nil {
		return err
	}
	if w.limits.Files > 1 {
		if err := os.Rename(w.path, RotatedLogPath(w.path, 1)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("rotate log %s: %w", w.path, err)
		}
	} else if err := os.Truncate(w.path, 0); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("rotate log %s: %w", w.path, err)
	}
	return w.ensureOpen()
}

// report passes err to the callback once per run of failures.
func (w *RotatingWriter) report(err error) {
	if w.failing {
		return
	}
	w.failing = true
	if w.onError != nil {
		w.onError(err)
	}
}

// OpenChildLog opens (creating it and its directory when missing) the log
// file at path for appending. The returned descriptor is what a child's
// stdout and stderr are set to.
func OpenChildLog(path string) (*os.File, error) { return openAppend(path) }

// openAppend opens path for appending, creating it and its directory.
func openAppend(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), logDirPerm); err != nil {
		return nil, fmt.Errorf("create log directory %s: %w", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, logFilePerm)
	if err != nil {
		return nil, fmt.Errorf("open log %s: %w", path, err)
	}
	return f, nil
}

// EnforceLogCap applies limits (incomplete limits mean
// DefaultRotationLimits) to a live log another process appends to. When
// the file at path has passed its cap, the generations shift, the file's
// newest FileCap bytes become generation 1 (dropped when Files is 1) and
// the live file is truncated to zero. Writes the other process makes
// between the copy and the truncation are lost. A missing file is not an
// error.
func EnforceLogCap(path string, limits RotationLimits) error {
	limits = limits.orDefault()
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat log %s: %w", path, err)
	}
	if info.Size() <= limits.FileCap {
		return nil
	}
	if limits.Files > 1 {
		if err := shiftGenerations(path, limits.Files); err != nil {
			return err
		}
		if err := copyTail(path, RotatedLogPath(path, 1), limits.FileCap); err != nil {
			return err
		}
	}
	if err := os.Truncate(path, 0); err != nil {
		return fmt.Errorf("truncate log %s: %w", path, err)
	}
	return nil
}

// shiftGenerations drops the oldest rotated generation of path and
// renames each remaining one a generation older, leaving generation 1
// free. files counts the live file.
func shiftGenerations(path string, files int) error {
	if files <= 1 {
		return nil
	}
	oldest := RotatedLogPath(path, files-1)
	if err := os.Remove(oldest); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("rotate log %s: %w", path, err)
	}
	for gen := files - 2; gen >= 1; gen-- {
		if err := os.Rename(RotatedLogPath(path, gen), RotatedLogPath(path, gen+1)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("rotate log %s: %w", path, err)
		}
	}
	return nil
}

// copyTail writes the last n bytes of src to dst (replacing dst).
func copyTail(src, dst string, n int64) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("rotate log %s: %w", src, err)
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return fmt.Errorf("rotate log %s: %w", src, err)
	}
	if off := info.Size() - n; off > 0 {
		if _, err := in.Seek(off, io.SeekStart); err != nil {
			return fmt.Errorf("rotate log %s: %w", src, err)
		}
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, logFilePerm)
	if err != nil {
		return fmt.Errorf("rotate log %s: %w", src, err)
	}
	if _, err := io.Copy(out, io.LimitReader(in, n)); err != nil {
		_ = out.Close()
		return fmt.Errorf("rotate log %s: %w", src, err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("rotate log %s: %w", src, err)
	}
	return nil
}

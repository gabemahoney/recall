package embedgate

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// EnvLog names the RECALL_EMBED_GATE_LOG test seam: the path of a file
// to which serve's gate appends one JSON line per completed batch and
// one per stretch start or end. Unset or empty (the production default)
// is off. Open and write failures are swallowed, as for the fake
// embedder's RECALL_FAKE_CALL_LOG_FILE: the seam never blocks, slows or
// fails an admission or an embed call.
const EnvLog = "RECALL_EMBED_GATE_LOG"

// Line is one line of the RECALL_EMBED_GATE_LOG file: a JSON object
// holding exactly one of Batch (a completed batch, written at its
// completion) or Stretch (a stretch start or end, written as it
// happens). Lines carry counts, labels, sequence numbers and times
// only. Lines from concurrent batches may appear out of sequence order;
// BatchRecord.Seq gives the admission order.
type Line struct {
	// Batch is set on a batch line.
	Batch *BatchRecord `json:"batch,omitempty"`
	// Stretch is set on a stretch line.
	Stretch *StretchEvent `json:"stretch,omitempty"`
}

// DecodeLine decodes one log line (with or without its trailing
// newline). It refuses unknown fields, trailing data, a line holding
// neither or both forms, and a form missing a required field.
func DecodeLine(b []byte) (Line, error) {
	l, err := decodeLine(b)
	if err != nil {
		return Line{}, fmt.Errorf("embedgate: decoding log line: %w", err)
	}
	return l, nil
}

func decodeLine(b []byte) (Line, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var l Line
	if err := dec.Decode(&l); err != nil {
		return Line{}, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Line{}, errors.New("trailing data after the JSON object")
	}
	if err := l.validate(); err != nil {
		return Line{}, err
	}
	return l, nil
}

// DecodeLines decodes a whole log, one Line per newline-terminated
// line, in file order. An empty reader yields no lines. A malformed
// line, an empty line or a final line with no newline (a truncated
// write) is an error naming its 1-based line number.
func DecodeLines(r io.Reader) ([]Line, error) {
	br := bufio.NewReader(r)
	var lines []Line
	for n := 1; ; n++ {
		raw, err := br.ReadBytes('\n')
		switch {
		case errors.Is(err, io.EOF) && len(raw) == 0:
			return lines, nil
		case errors.Is(err, io.EOF):
			return nil, fmt.Errorf("embedgate: log line %d is truncated: no trailing newline", n)
		case err != nil:
			return nil, fmt.Errorf("embedgate: reading log line %d: %w", n, err)
		}
		l, derr := decodeLine(raw)
		if derr != nil {
			return nil, fmt.Errorf("embedgate: decoding log line %d: %w", n, derr)
		}
		lines = append(lines, l)
	}
}

func (l Line) validate() error {
	switch {
	case l.Batch != nil && l.Stretch != nil:
		return errors.New("line holds both a batch and a stretch")
	case l.Batch != nil:
		b := l.Batch
		switch {
		case b.Seq == 0:
			return errors.New("batch line has no seq")
		case !b.Kind.Valid():
			return fmt.Errorf("batch line has unknown kind %q", b.Kind)
		case b.Side != b.Kind.Side():
			return fmt.Errorf("batch line side %q does not match kind %q", b.Side, b.Kind)
		case b.Inputs < 0:
			return errors.New("batch line has a negative input count")
		case b.Reached.IsZero() || b.Admitted.IsZero() || b.Completed.IsZero():
			return errors.New("batch line lacks a reached, admitted or completed time")
		}
	case l.Stretch != nil:
		s := l.Stretch
		switch {
		case s.ID == 0:
			return errors.New("stretch line has no id")
		case s.Producer == "":
			return errors.New("stretch line has no producer")
		case s.Edge != EdgeStart && s.Edge != EdgeEnd:
			return fmt.Errorf("stretch line has unknown edge %q", s.Edge)
		case s.Time.IsZero():
			return errors.New("stretch line has no time")
		}
	default:
		return errors.New("line holds neither a batch nor a stretch")
	}
	return nil
}

// LogSink appends gate log lines to one file. Each line is written by
// one write call under the sink's mutex, so lines never interleave. The
// file is opened for append and created with owner-only permissions;
// open and write failures are swallowed, and a failed open is retried
// on the next write. A nil *LogSink is off: Write and Close do nothing.
type LogSink struct {
	path string

	mu     sync.Mutex
	f      *os.File
	closed bool
}

// NewLogSink returns a sink appending to path, or nil (off) for an
// empty path. It opens the file at once, creating it if needed; an
// open failure is swallowed.
func NewLogSink(path string) *LogSink {
	if path == "" {
		return nil
	}
	s := &LogSink{path: path}
	s.openLocked()
	return s
}

// LogSinkFromEnv returns the sink named by EnvLog, or nil when the
// variable is unset or empty, in which case no file is created or
// touched. Serve builds its gate's sink with it.
func LogSinkFromEnv() *LogSink {
	return NewLogSink(os.Getenv(EnvLog))
}

// openLocked opens the file if it is not open; failures are swallowed
// (test-tier seam, as RECALL_FAKE_CALL_LOG_FILE).
func (s *LogSink) openLocked() {
	if s.f != nil {
		return
	}
	f, err := os.OpenFile(s.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	s.f = f
}

// Write appends l as one JSON line. Errors are swallowed. After Close,
// or on a nil sink, it does nothing.
func (s *LogSink) Write(l Line) {
	if s == nil {
		return
	}
	b, err := json.Marshal(l)
	if err != nil {
		return // unreachable: Line holds only plain fields and times
	}
	b = append(b, '\n')
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.openLocked()
	if s.f == nil {
		return
	}
	_, _ = s.f.Write(b) // swallowed: the seam never fails an admission
}

// Close closes the file, if open, and turns later writes into no-ops.
// It returns the file's close error; calls after the first return nil.
func (s *LogSink) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}

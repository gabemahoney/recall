// Package testingester provides a deterministic scripted ingester that
// replays a declared sequence of ingest events through the standard
// core sink. It is a non-test package (no _test.go, no build tags) so
// the Task 4 testkit and any future acceptance suite can import it.
//
// # Corpus file format (also the testingester input format)
//
// This file defines the testingester and seed-corpus format: ONE JSON
// Lines file, one JSON-encoded event per line, which is both the input
// to this ingester and the on-disk shape of the testkit seed corpus
// (testkit/testdata/corpus). It is unchanged, and there are no further
// variants of this format.
//
// It is NOT the JSONL connector format v1. That format belongs to the
// JSONL connector (package internal/ingest/jsonl): a file that opens
// with a "recall-jsonl" header line, followed by poster, conversation,
// message, edit and delete records. The two formats share only the
// JSON Lines framing. The JSONL connector refuses a testingester
// corpus as an unknown format (malformed_source at line 1), and this
// ingester does not read connector files.
//
// Each line is a JSON object matching the wire shape defined in this
// file (Line). Exactly one of new_item / edit / delete is populated
// per line, chosen by the "kind" discriminator. Blank lines and lines
// beginning with '#' are skipped so authored corpora can be commented.
//
// Example:
//
//	# --- fresh conversation ---
//	{"kind":"new","new_item":{"source":"slack","external_id":"C1.1","timestamp":"2026-09-16T00:00:00Z","author":"alice","text":"hello","metadata_json":"{\"channel\":\"C1\"}"}}
//	{"kind":"new","new_item":{"source":"slack","external_id":"C1.2","timestamp":"2026-09-16T00:00:01Z","author":"bob","text":"hi"}}
//	{"kind":"edit","edit":{"source":"slack","external_id":"C1.2","new_text":"hi alice"}}
//	{"kind":"delete","delete":{"source":"slack","external_id":"C1.1"}}
//
// Determinism guarantees:
//
//   - Events are emitted in the ORDER they appear in the file / slice.
//     No reordering, no batching, no concurrency.
//   - Timestamps are consumed as authored (RFC 3339). The ingester
//     never reads the wall clock.
//   - Metadata blobs are opaque strings; the ingester does not
//     re-encode or normalize them.
//
// This format is intentionally minimal: no schema version, no envelope.
// If Task 4 needs metadata about the corpus itself (a name, a seed
// note) that lives outside the JSONL file — the file is data only.
package testingester

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// Line is the on-wire JSON shape of one corpus line. It intentionally
// mirrors ingest.Event but uses pointer-and-tag fields that survive a
// JSON round-trip (ingest.Event's time.Time fields would too, but Line
// gives the format its own name so schema evolution can happen here
// without touching the runtime event type).
type Line struct {
	Kind    string       `json:"kind"`
	NewItem *NewItemLine `json:"new_item,omitempty"`
	Edit    *EditLine    `json:"edit,omitempty"`
	Delete  *DeleteLine  `json:"delete,omitempty"`
}

// NewItemLine mirrors ingest.NewItem with JSON tags. Timestamp is
// RFC 3339; empty strings for optional fields mean "unset".
type NewItemLine struct {
	Source       string    `json:"source"`
	ExternalID   string    `json:"external_id"`
	Scope        string    `json:"scope,omitempty"`
	Timestamp    time.Time `json:"timestamp"`
	Author       string    `json:"author,omitempty"`
	SourceRef    string    `json:"source_ref,omitempty"`
	Text         string    `json:"text"`
	MetadataJSON string    `json:"metadata_json,omitempty"`
}

// EditLine mirrors ingest.Edit.
type EditLine struct {
	Source     string `json:"source"`
	ExternalID string `json:"external_id"`
	NewText    string `json:"new_text"`
}

// DeleteLine mirrors ingest.Delete.
type DeleteLine struct {
	Source     string `json:"source"`
	ExternalID string `json:"external_id"`
}

// ReadJSONL parses a JSONL corpus stream into an event slice. Blank
// lines and lines whose first non-whitespace character is '#' are
// skipped. The parser is strict about kind discriminators — a line
// with kind="new" but no new_item block, or an unknown kind, is a
// hard error so a malformed corpus fails loudly at load time.
func ReadJSONL(r io.Reader) ([]ingest.Event, error) {
	scanner := bufio.NewScanner(r)
	// Corpus lines can be long (a whole Slack message); grow the scan
	// buffer to 1 MiB to accommodate reasonable pastes without silent
	// truncation.
	scanner.Buffer(make([]byte, 64*1024), 1<<20)

	var events []ingest.Event
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" || strings.HasPrefix(raw, "#") {
			continue
		}
		var line Line
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			return nil, fmt.Errorf("testingester: line %d: %w", lineNo, err)
		}
		ev, err := line.ToEvent()
		if err != nil {
			return nil, fmt.Errorf("testingester: line %d: %w", lineNo, err)
		}
		events = append(events, ev)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("testingester: scan: %w", err)
	}
	return events, nil
}

// WriteJSONL encodes events back to the corpus file format. Round-trips
// with ReadJSONL to preserve determinism: reading and re-writing a
// well-formed corpus yields byte-identical output (modulo comment /
// blank-line stripping).
func WriteJSONL(w io.Writer, events []ingest.Event) error {
	bw := bufio.NewWriter(w)
	for i, ev := range events {
		line, err := EventToLine(ev)
		if err != nil {
			return fmt.Errorf("testingester: event %d: %w", i, err)
		}
		b, err := json.Marshal(line)
		if err != nil {
			return fmt.Errorf("testingester: event %d marshal: %w", i, err)
		}
		if _, err := bw.Write(b); err != nil {
			return err
		}
		if err := bw.WriteByte('\n'); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// ToEvent converts a parsed Line into the runtime ingest.Event. It
// enforces the "exactly one payload matches kind" invariant.
func (l Line) ToEvent() (ingest.Event, error) {
	switch ingest.Kind(l.Kind) {
	case ingest.KindNewItem:
		if l.NewItem == nil {
			return ingest.Event{}, fmt.Errorf("kind=%q missing new_item", l.Kind)
		}
		n := ingest.NewItem{
			Source:       l.NewItem.Source,
			ExternalID:   l.NewItem.ExternalID,
			Scope:        l.NewItem.Scope,
			Timestamp:    l.NewItem.Timestamp.UTC(),
			Author:       l.NewItem.Author,
			SourceRef:    l.NewItem.SourceRef,
			Text:         l.NewItem.Text,
			MetadataJSON: l.NewItem.MetadataJSON,
		}
		return ingest.Event{Kind: ingest.KindNewItem, NewItem: &n}, nil
	case ingest.KindEdit:
		if l.Edit == nil {
			return ingest.Event{}, fmt.Errorf("kind=%q missing edit", l.Kind)
		}
		e := ingest.Edit{Source: l.Edit.Source, ExternalID: l.Edit.ExternalID, NewText: l.Edit.NewText}
		return ingest.Event{Kind: ingest.KindEdit, Edit: &e}, nil
	case ingest.KindDelete:
		if l.Delete == nil {
			return ingest.Event{}, fmt.Errorf("kind=%q missing delete", l.Kind)
		}
		d := ingest.Delete{Source: l.Delete.Source, ExternalID: l.Delete.ExternalID}
		return ingest.Event{Kind: ingest.KindDelete, Delete: &d}, nil
	default:
		return ingest.Event{}, fmt.Errorf("unknown kind %q", l.Kind)
	}
}

// EventToLine is the inverse of Line.ToEvent.
func EventToLine(ev ingest.Event) (Line, error) {
	switch ev.Kind {
	case ingest.KindNewItem:
		if ev.NewItem == nil {
			return Line{}, fmt.Errorf("new-item event missing payload")
		}
		return Line{
			Kind: string(ingest.KindNewItem),
			NewItem: &NewItemLine{
				Source:       ev.NewItem.Source,
				ExternalID:   ev.NewItem.ExternalID,
				Scope:        ev.NewItem.Scope,
				Timestamp:    ev.NewItem.Timestamp.UTC(),
				Author:       ev.NewItem.Author,
				SourceRef:    ev.NewItem.SourceRef,
				Text:         ev.NewItem.Text,
				MetadataJSON: ev.NewItem.MetadataJSON,
			},
		}, nil
	case ingest.KindEdit:
		if ev.Edit == nil {
			return Line{}, fmt.Errorf("edit event missing payload")
		}
		return Line{
			Kind: string(ingest.KindEdit),
			Edit: &EditLine{Source: ev.Edit.Source, ExternalID: ev.Edit.ExternalID, NewText: ev.Edit.NewText},
		}, nil
	case ingest.KindDelete:
		if ev.Delete == nil {
			return Line{}, fmt.Errorf("delete event missing payload")
		}
		return Line{
			Kind:   string(ingest.KindDelete),
			Delete: &DeleteLine{Source: ev.Delete.Source, ExternalID: ev.Delete.ExternalID},
		}, nil
	default:
		return Line{}, fmt.Errorf("unknown event kind %q", ev.Kind)
	}
}

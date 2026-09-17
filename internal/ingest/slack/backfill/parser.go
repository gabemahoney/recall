package backfill

// Tolerant walker over a slackdump export tree.
//
// # Why tolerant, and not schema-strict
//
// slackdump is an out-of-tree tool whose output shape recall does not
// control. A schema-strict parser would tie recall's ingest to a
// specific slackdump version; a single upstream field rename would
// silently halt backfill for every deployment. Instead the walker:
//
//   - Skips files it cannot recognise as JSON message arrays without
//     failing the run (they may be users.json, channels.json, or a
//     future auxiliary file we do not care about).
//   - Deserialises each message into slack.Message via json.Unmarshal.
//     Unknown fields are ignored by design (encoding/json's default),
//     so upstream additions never break the parse.
//   - Reports malformed entries as diagnostics and CONTINUES past them.
//     One corrupt record does not stop the archive.
//
// The trade-off is intentional: recall would rather ingest 999 messages
// out of 1000 and record the 1 skip than refuse the whole channel
// because slackdump added a field.
//
// # Output shape
//
// WalkExport emits ingest.Event values via a caller-supplied emit
// function. It calls slack.MapNewMessage per record so the mapping
// policy (skip-list, DM guard, metadata shape) lives in exactly one
// place. Edits and deletes are NOT emitted from backfill: the export is
// a snapshot, edit / delete propagation is E13's job on the live tail.
//
// # HWM interaction
//
// WalkExport accepts an After lower bound. Messages with ts <= After are
// silently skipped so a resumed backfill does not re-emit history the
// prior run already enqueued. The comparison is strictly greater: a
// message whose ts equals After is skipped (it was already emitted by
// the run that advanced the mark to that value).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
)

// Diagnostic is a single parse-time issue the walker recorded but did
// not fatally propagate. Callers surface these on operator-facing logs;
// the coordinator does not decide policy on them (a channel with 500
// diagnostics is not a failure — it is an odd archive worth reading).
type Diagnostic struct {
	// Path is the file that produced the diagnostic. Empty when the
	// issue was tree-level (e.g. root missing).
	Path string
	// Reason is a short human-readable description.
	Reason string
	// Err is the underlying error when one exists.
	Err error
}

// Error formats the diagnostic for a log line. Kept simple; callers
// wanting structured output type-assert on the fields.
func (d Diagnostic) Error() string {
	if d.Err != nil {
		return fmt.Sprintf("slack-backfill: %s: %s: %v", d.Path, d.Reason, d.Err)
	}
	return fmt.Sprintf("slack-backfill: %s: %s", d.Path, d.Reason)
}

// WalkResult summarises one channel's parse. All fields are advisory;
// the coordinator decides mark-advancement on the presence or absence of
// a fatal error, not on these counts.
type WalkResult struct {
	// FilesRead is the number of JSON files the walker successfully
	// opened AND at least attempted to parse.
	FilesRead int
	// MessagesSeen is the number of message-shaped records the walker
	// decoded before mapping applied its skip rules.
	MessagesSeen int
	// MessagesEmitted is the number of ingest.Event calls emit was
	// invoked with. Skipped subtypes, empty content, DM guards, and
	// After-lower-bound skips all reduce this below MessagesSeen.
	MessagesEmitted int
	// LatestTs is the largest ts (as a time.Time) the walker actually
	// EMITTED. The coordinator uses this as the new high-water mark
	// AFTER the emit fan-out has drained cleanly. Zero value means "no
	// messages emitted".
	LatestTs time.Time
	// Diagnostics is the list of non-fatal issues recorded during the
	// walk. Nil when the walk was clean.
	Diagnostics []Diagnostic
}

// EmitFunc is the caller's per-event callback. Returning a non-nil error
// aborts the walk — the coordinator interprets that as "sink write
// failed" and does NOT advance the mark, leaving the channel's history
// exactly where it was before the run.
type EmitFunc func(context.Context, ingest.Event) error

// WalkExport parses every JSON file under root, feeds each message
// through slack.MapNewMessage with the caller-supplied Channel context,
// and invokes emit for every event that maps cleanly. Messages with a
// ts <= after are silently skipped so a resumed backfill does not
// duplicate previously-ingested history.
//
// A nil emit is rejected: the walker's job IS to emit; a nil callback is
// a wiring bug. A missing root is a diagnostic-plus-nil-result, not a
// fatal error — an empty channel is a valid outcome (a fresh channel the
// bot was just added to might export to a directory with zero message
// files).
func WalkExport(ctx context.Context, root string, ch slack.Channel, after time.Time, emit EmitFunc) (WalkResult, error) {
	if emit == nil {
		return WalkResult{}, errors.New("backfill.WalkExport: emit is required")
	}
	var res WalkResult
	if strings.TrimSpace(root) == "" {
		return res, errors.New("backfill.WalkExport: root is required")
	}
	// A missing root is treated as "empty channel" — see comment above.
	if _, err := os.Stat(root); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Path:   root,
				Reason: "export root missing (treated as empty channel)",
				Err:    err,
			})
			return res, nil
		}
		return res, fmt.Errorf("backfill.WalkExport: stat root %q: %w", root, err)
	}

	files, walkErr := gatherJSONFiles(root)
	if walkErr != nil {
		// A partial listing is still useful; record and continue with
		// whatever came back.
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Path:   root,
			Reason: "walk error (parse continued with partial listing)",
			Err:    walkErr,
		})
	}

	for _, path := range files {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		diag, fatal, ok := parseFile(ctx, path, ch, after, emit, &res)
		if fatal != nil {
			// Sink emit failure or ctx cancel: abort the walk and let
			// the coordinator refuse to advance the HWM.
			return res, fatal
		}
		if !ok {
			res.Diagnostics = append(res.Diagnostics, diag)
			continue
		}
	}
	return res, nil
}

// gatherJSONFiles collects the JSON files under root in a deterministic
// order (sorted by path). Determinism matters because the mark-advance
// invariant is "advance to the LATEST ts EMITTED" — if we walked files
// in map order and emit failed halfway, the mark could still be correct,
// but debugging what was and was not emitted would be harder. Sorted
// input makes the trace reproducible.
func gatherJSONFiles(root string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			// Continue walking past a permission error on one subtree;
			// the tolerant policy is applied consistently.
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasSuffix(strings.ToLower(d.Name()), ".json") {
			return nil
		}
		// slackdump's users.json / channels.json / workspace.json are
		// metadata, not message arrays. Skipping by well-known names
		// avoids a wasted decode attempt and a diagnostic per skip;
		// the parse-time shape check still catches any we forgot.
		switch strings.ToLower(d.Name()) {
		case "users.json", "channels.json", "workspace.json", "dms.json", "mpims.json":
			return nil
		}
		out = append(out, path)
		return nil
	})
	sort.Strings(out)
	return out, err
}

// rawMessage is the intermediate shape the tolerant parser uses: every
// field is optional and typed loosely (json.RawMessage / string) so a
// malformed entry deserialises without panic. Missing fields collapse
// to zero values; the mapping layer decides whether that entry is
// emittable.
type rawMessage struct {
	Type      string          `json:"type"`
	Subtype   string          `json:"subtype"`
	User      string          `json:"user"`
	BotID     string          `json:"bot_id"`
	Username  string          `json:"username"`
	Text      string          `json:"text"`
	Blocks    json.RawMessage `json:"blocks"`
	Ts        string          `json:"ts"`
	Permalink string          `json:"permalink"`
}

// toSlackMessage converts the loose raw shape into the mapping's
// slack.Message. Kept as a helper so the field list has ONE
// authoritative site to change if the mapping's message shape grows.
func (r rawMessage) toSlackMessage() slack.Message {
	return slack.Message{
		Type:      r.Type,
		Subtype:   r.Subtype,
		User:      r.User,
		BotID:     r.BotID,
		Username:  r.Username,
		Text:      r.Text,
		Blocks:    r.Blocks,
		Ts:        r.Ts,
		Permalink: r.Permalink,
	}
}

// parseFile reads one JSON file, decodes it as an array of loose
// message records, and drives the mapping+emit pipeline per record. A
// file that is not a JSON array is skipped with a diagnostic returned
// (the walker records it); a single malformed record inside an
// otherwise-good array is skipped with an in-result diagnostic while
// parsing of the remaining records continues.
//
// Returns:
//   - (Diagnostic{}, nil, true): file processed cleanly (per-record
//     skips are already recorded on res.Diagnostics).
//   - (Diagnostic{...}, nil, false): the file itself was unusable
//     (not a JSON array, unreadable); caller records the diagnostic
//     and continues with the next file.
//   - (Diagnostic{}, err, false): FATAL — sink emit failed or ctx
//     cancelled; caller aborts the walk and refuses to advance HWM.
func parseFile(ctx context.Context, path string, ch slack.Channel, after time.Time, emit EmitFunc, res *WalkResult) (Diagnostic, error, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Diagnostic{Path: path, Reason: "read failed", Err: err}, nil, false
	}
	// Decode as an array of json.RawMessage first so we can iterate
	// entry-by-entry and skip malformed records without losing the
	// well-formed ones after them. A top-level object (not an array)
	// gets a diagnostic and skip: it is a metadata file we do not
	// recognise, not a message archive.
	var records []json.RawMessage
	if err := json.Unmarshal(data, &records); err != nil {
		return Diagnostic{Path: path, Reason: "not a JSON array of messages (skipped)", Err: err}, nil, false
	}
	res.FilesRead++
	for idx, raw := range records {
		if err := ctx.Err(); err != nil {
			return Diagnostic{}, err, false
		}
		var rm rawMessage
		if err := json.Unmarshal(raw, &rm); err != nil {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Path:   fmt.Sprintf("%s#%d", path, idx),
				Reason: "malformed message record (skipped)",
				Err:    err,
			})
			continue
		}
		res.MessagesSeen++
		msg := rm.toSlackMessage()
		if shouldSkipByHWM(msg.Ts, after) {
			continue
		}
		ev, ok, err := slack.MapNewMessage(ch, msg)
		if err != nil {
			// A mapping error is a diagnostic — the ts was likely
			// unparseable. Skip and continue.
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Path:   fmt.Sprintf("%s#%d", path, idx),
				Reason: "mapping rejected message (skipped)",
				Err:    err,
			})
			continue
		}
		if !ok {
			// Legitimate skip (DM guard, closed skip-list, empty
			// content). Not a diagnostic — those are decisions, not
			// problems.
			continue
		}
		if err := emit(ctx, ev); err != nil {
			// Emit failure is FATAL to the walk: it means the sink
			// could not persist. The coordinator must not advance the
			// HWM. Record a diagnostic AND propagate the error so the
			// outer walker aborts.
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Path:   fmt.Sprintf("%s#%d", path, idx),
				Reason: "sink emit failed",
				Err:    err,
			})
			return Diagnostic{}, fmt.Errorf("backfill.WalkExport: emit %s#%d: %w", path, idx, err), false
		}
		res.MessagesEmitted++
		if ts, err := parseSlackTs(msg.Ts); err == nil {
			if ts.After(res.LatestTs) {
				res.LatestTs = ts
			}
		}
	}
	return Diagnostic{}, nil, true
}

// shouldSkipByHWM reports whether a message with the given raw ts should
// be skipped because it is at or below the persisted mark. The mark is
// treated as a STRICTLY-GREATER lower bound — a ts exactly equal to the
// mark was already emitted by the prior run.
//
// An unparseable ts returns false (do not skip): the mapping layer will
// reject the message anyway, and letting it flow through gives us a
// diagnostic at the mapping stage rather than a silent drop here.
func shouldSkipByHWM(rawTs string, after time.Time) bool {
	if after.IsZero() {
		return false
	}
	ts, err := parseSlackTs(rawTs)
	if err != nil {
		return false
	}
	return !ts.After(after)
}

// parseSlackTs parses a Slack "1699999999.123456" ts into UTC time. Kept
// as an internal helper (rather than reaching into slack.parseTs, which
// is unexported) so this package has zero non-public surface with
// internal/ingest/slack beyond the exported mapping API.
func parseSlackTs(ts string) (time.Time, error) {
	if ts == "" {
		return time.Time{}, errors.New("empty ts")
	}
	secStr, fracStr, hasFrac := strings.Cut(ts, ".")
	var sec, nsec int64
	if _, err := fmt.Sscanf(secStr, "%d", &sec); err != nil {
		return time.Time{}, fmt.Errorf("bad ts %q: %w", ts, err)
	}
	if hasFrac && fracStr != "" {
		padded := fracStr
		if len(padded) < 9 {
			padded = padded + strings.Repeat("0", 9-len(padded))
		} else if len(padded) > 9 {
			padded = padded[:9]
		}
		if _, err := fmt.Sscanf(padded, "%d", &nsec); err != nil {
			return time.Time{}, fmt.Errorf("bad ts frac %q: %w", ts, err)
		}
	}
	return time.Unix(sec, nsec).UTC(), nil
}

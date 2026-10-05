// Package jsonl is the JSONL connector (SR-6): a real connector that
// implements the full ingest.Connector contract over one file in
// format v1 (format.go). It is distinct from the testingester corpus
// format, which it refuses as an unknown format.
//
// # Reading
//
// The connector keeps, in memory, a view of the file read so far: the
// posters with their current state, the declared conversations with
// their current members, and an index of every message, edit and
// delete record (its byte range, and a message's author name at
// ingest). The
// view is rebuilt from the whole file on the first cycle after a start
// and whenever the file was replaced; otherwise each cycle reads on
// from the in-memory position, so it parses only the records appended
// since the last cycle.
//
// A line counts only once it is complete: a final line without its
// newline is read when it already holds a complete JSON value, and is
// otherwise left for the next cycle (a write in progress).
//
// # Positions and cursors
//
// Positions are byte offsets at line boundaries, each with a
// fingerprint of the file content around it: a hash of the first 4 KiB
// before it and of the 256 bytes just before it. Each conversation's
// durable cursor (stored by core, never in health) is such a position:
// the end of the last record of that conversation delivered, or the
// end of the cycle's read. Fetch serves the conversation's indexed
// records at or after its cursor, re-reading each one from the file,
// so messages before a stored cursor are never emitted again, and a
// restart, which rebuilds the view from the whole file, re-emits
// nothing that was stored.
//
// # Shrink and replacement
//
// The file is treated as replaced, and re-read from the start, when it
// is no longer the same file (os.SameFile against the previous
// cycle's), when it is shorter than the in-memory position, or when the
// fingerprint at that position no longer matches; the last check
// catches a rewrite that is not shorter. A cursor whose fingerprint
// does not match the current file is read from the start of the file.
// Re-delivered messages are absorbed by core idempotency, so nothing is
// duplicated. A rewrite that keeps both the first 4 KiB and the bytes
// just before the position is indistinguishable from an append.
//
// # Errors
//
//   - A missing or unreadable file fails StartCycle with
//     source_unavailable: the runner refreshes no membership (rows
//     unchanged, failed snapshots) and the view is kept.
//   - A header that is missing, of another format (a testingester
//     corpus) or of another version fails StartCycle with
//     malformed_source: nothing from the file is applied.
//   - A malformed record after the header is a part-way failure (see
//     ingest.Connector, "A read that fails part-way"): the records
//     before it are served, membership included, every Membership call
//     returns its report with the error, Fetch serves messages up to
//     it, and EndCycle returns the error with its 1-based line. The
//     position stays at the bad line, so the next cycle reads it again
//     and resumes once it is fixed.
//   - A conversation listed in the previous cycle that a failed read
//     did not reach (a re-read from the start that stopped before its
//     declaration) is still listed, with its previous name and kind, so
//     it stays included. It gets no membership from the old view, which
//     may no longer match the file: Membership returns the zero report
//     with the error (rows unchanged, failed snapshot), and Fetch
//     returns the error (cursor and backfill unchanged). Once a read
//     succeeds, only the conversations the file declares are listed. On
//     the first read after a start there is no previous cycle, so only
//     the conversations declared before the bad line are listed.
//
// # Posters
//
// A poster record restates the poster's state; fields it omits keep
// their value, and an empty name counts as omitted. Each poster record
// read while the connector runs is queued as one poster report of the
// state after that record, and reported through PosterChangeReporter
// and Posters in file order, so a rename and a rename back read in one
// cycle accrue both names in order. A rebuild queues one report per
// poster, of its current state, instead.
//
// A conversation record's members replace the conversation's members
// (membership is always complete); its name and conversation_kind,
// when omitted (or, for the name, empty), keep their values. Every
// declared conversation is included.
//
// A message without author_name takes its author's current name from
// the poster records before it, or none. Authors, mentions and
// members without a poster record are reported through messages and
// membership, so core creates them.
//
// The package imports nothing from internal/store.
package jsonl

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
)

// DefaultPageSize is the most records one Fetch page holds.
const DefaultPageSize = 500

// Fingerprint windows: the head and tail byte counts hashed around a
// position.
const (
	headWindow = 4096
	tailWindow = 256
)

// cursorPrefix starts every cursor this connector returns; the version
// lets a later format change its shape.
const cursorPrefix = "jsonl1:"

// Option tunes New.
type Option func(*Connector)

// WithPageSize sets the most records one Fetch page holds. n <= 0
// keeps DefaultPageSize.
func WithPageSize(n int) Option {
	return func(c *Connector) {
		if n > 0 {
			c.pageSize = n
		}
	}
}

// Connector is the JSONL connector over one file. Construct with New.
// It is safe for concurrent use, though the runner calls it from one
// goroutine at a time. Fetch is served only between StartCycle and
// EndCycle.
type Connector struct {
	path     string
	pageSize int

	mu sync.Mutex

	// Read state.
	parser *Parser
	pos    int64 // next unread byte, at a line boundary
	posFP  fingerprint
	prevFI os.FileInfo
	// midLine: the last line read had no newline, so a leading newline
	// at pos ends that line and is not a new one.
	midLine bool

	// View.
	posters     map[string]*posterState
	posterOrder []string
	convs       map[string]*convState
	convOrder   []string
	index       map[string][]entry
	queue       []ingest.PosterReport

	// listed are the conversations Conversations lists, set by each
	// StartCycle that reads the file (none after a header failure).
	listed []ingest.Conversation
	// included is what the last successful StartCycle listed. Unlike
	// the view, it survives a re-read from the start and a failed
	// StartCycle, as the instance's included conversations do.
	included []ingest.Conversation
	// carried are the listed conversations the cycle's failed read did
	// not declare (see list).
	carried map[string]bool

	// Current cycle.
	f       *os.File
	size    int64
	limit   int64
	limitFP fingerprint
	failure *ingest.Error
}

type posterState struct {
	name  string
	isBot ingest.Flag
	gone  ingest.Flag
}

type convState struct {
	name    string
	kind    ingest.ConversationKind
	members []string
}

// entry locates one message, edit or delete record in the file: the
// byte range of its line.
type entry struct {
	start, end int64
	// authorName is a message's author name at ingest, resolved when
	// the record was read.
	authorName string
}

var (
	_ ingest.Connector            = (*Connector)(nil)
	_ ingest.PosterChangeReporter = (*Connector)(nil)
)

// New returns a connector over the file at path. Nothing is read until
// the first StartCycle.
func New(path string, opts ...Option) (*Connector, error) {
	if path == "" {
		return nil, errors.New("jsonl.New: empty path")
	}
	c := &Connector{path: path, pageSize: DefaultPageSize}
	for _, o := range opts {
		o(c)
	}
	c.reset()
	return c, nil
}

// reset empties the view and moves the position to the start of the
// file.
func (c *Connector) reset() {
	c.parser = NewParser()
	c.pos = 0
	c.posFP = fingerprint{}
	c.midLine = false
	c.posters = make(map[string]*posterState)
	c.posterOrder = nil
	c.convs = make(map[string]*convState)
	c.convOrder = nil
	c.index = make(map[string][]entry)
	c.queue = nil
}

// StartCycle opens the file and reads it: from the start after a start
// or a replacement, otherwise from the in-memory position.
func (c *Connector) StartCycle(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeFile()
	c.failure = nil
	c.carried = nil
	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := os.Open(c.path)
	if err != nil {
		return unavailable("cannot open the file", err)
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return unavailable("cannot read the file", err)
	}
	if !fi.Mode().IsRegular() {
		f.Close()
		return unavailable("not a regular file", nil)
	}
	size := fi.Size()
	if c.replaced(f, fi) {
		c.reset()
	}
	rebuild := c.pos == 0
	if err := c.read(f, size, rebuild); err != nil {
		f.Close()
		return err
	}
	c.prevFI = fi
	if !c.parser.HeaderSeen() {
		// Nothing from the file applies: an empty file, or a header
		// that is missing, of another format or of another version.
		herr := c.failure
		if herr == nil {
			herr = missingHeader()
		}
		f.Close()
		c.reset()
		c.listed = nil
		c.failure = nil
		return herr
	}
	fp, err := fingerprintAt(f, c.pos)
	if err != nil {
		f.Close()
		return unavailable("cannot read the file", err)
	}
	c.posFP = fp
	if rebuild {
		c.queue = c.queue[:0]
		for _, id := range c.posterOrder {
			c.queue = append(c.queue, c.report(id))
		}
	}
	c.list()
	c.f, c.size, c.limit, c.limitFP = f, size, c.pos, fp
	return nil
}

// list sets the conversations listed this cycle: those the view
// declares, in declaration order, then, when the read failed part-way,
// every conversation the last successful StartCycle listed that the
// view does not declare, with its descriptor from then, in its order
// from then. Those are carried: still included, but with no membership
// or records from this read. A failed read that re-read the file from
// the start can stop before a declaration the previous view had;
// without this, the conversation would stop being included because of
// the failure.
func (c *Connector) list() {
	listed := make([]ingest.Conversation, 0, len(c.convOrder))
	for _, id := range c.convOrder {
		cs := c.convs[id]
		listed = append(listed, ingest.Conversation{ID: id, Name: cs.name, Kind: cs.kind})
	}
	c.carried = nil
	if c.failure != nil {
		for _, pc := range c.included {
			if _, ok := c.convs[pc.ID]; ok {
				continue
			}
			if c.carried == nil {
				c.carried = make(map[string]bool)
			}
			c.carried[pc.ID] = true
			listed = append(listed, pc)
		}
	}
	c.listed, c.included = listed, listed
}

// replaced reports whether the file must be read from the start.
func (c *Connector) replaced(f *os.File, fi os.FileInfo) bool {
	if c.pos == 0 || c.prevFI == nil || !os.SameFile(c.prevFI, fi) || fi.Size() < c.pos {
		return true
	}
	return !c.posFP.matches(f, fi.Size())
}

// read parses the lines from pos up to size, applying each record to
// the view. A malformed line sets c.failure and stops the read with
// pos at that line. Only an I/O failure is returned.
func (c *Connector) read(f *os.File, size int64, rebuild bool) error {
	r := bufio.NewReaderSize(io.NewSectionReader(f, c.pos, size-c.pos), 64*1024)
	for {
		b, rerr := r.ReadBytes('\n')
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return unavailable("cannot read the file", rerr)
		}
		if len(b) == 0 {
			return nil
		}
		terminated := rerr == nil
		if c.midLine && b[0] == '\n' {
			// The newline ending a line already read without one.
			c.pos++
			c.midLine = false
			b = b[1:]
			if len(b) == 0 {
				continue
			}
		}
		if !terminated && !json.Valid(bytes.TrimSpace(b)) {
			return nil // a line still being written
		}
		rec, ok, perr := c.parser.Next(b)
		if perr != nil {
			var ce *ingest.Error
			if !errors.As(perr, &ce) {
				// Not wrapped: its text may hold file bytes.
				ce = &ingest.Error{Class: ingest.ClassMalformedSource}
			}
			c.failure = ce
			return nil
		}
		start := c.pos
		c.pos += int64(len(b))
		c.midLine = !terminated
		if ok {
			c.apply(rec, start, c.pos, rebuild)
		}
		if !terminated {
			return nil
		}
	}
}

// apply records one parsed record in the view.
func (c *Connector) apply(rec Record, start, end int64, rebuild bool) {
	switch rec.Kind {
	case KindPoster:
		p := c.poster(rec.Poster.ID)
		if trimmedNonEmpty(rec.Poster.Name) {
			p.name = *rec.Poster.Name
		}
		if rec.Poster.IsBot != nil {
			p.isBot = ingest.FlagOf(*rec.Poster.IsBot)
		}
		if rec.Poster.Gone != nil {
			p.gone = ingest.FlagOf(*rec.Poster.Gone)
		}
		if !rebuild {
			c.queue = append(c.queue, c.report(rec.Poster.ID))
		}
	case KindConversation:
		cr := rec.Conversation
		cs, ok := c.convs[cr.ID]
		if !ok {
			cs = &convState{}
			c.convs[cr.ID] = cs
			c.convOrder = append(c.convOrder, cr.ID)
		}
		cs.members = append([]string(nil), cr.Members...)
		if trimmedNonEmpty(cr.Name) {
			cs.name = *cr.Name
		}
		if cr.Kind != "" {
			cs.kind = cr.Kind
		}
	case KindMessage:
		m := rec.Message
		name := ""
		if trimmedNonEmpty(m.AuthorName) {
			name = *m.AuthorName
		} else if p, ok := c.posters[m.AuthorID]; ok {
			name = p.name
		}
		c.addEntry(m.ConversationID, entry{start: start, end: end, authorName: name})
	case KindEdit:
		c.addEntry(rec.Edit.ConversationID, entry{start: start, end: end})
	case KindDelete:
		c.addEntry(rec.Delete.ConversationID, entry{start: start, end: end})
	}
}

func (c *Connector) poster(id string) *posterState {
	p, ok := c.posters[id]
	if !ok {
		p = &posterState{}
		c.posters[id] = p
		c.posterOrder = append(c.posterOrder, id)
	}
	return p
}

func (c *Connector) addEntry(conversationID string, e entry) {
	c.index[conversationID] = append(c.index[conversationID], e)
}

// report is a poster's current state as a poster report.
func (c *Connector) report(id string) ingest.PosterReport {
	p := c.posters[id]
	return ingest.PosterReport{ID: id, Name: p.name, IsBot: p.isBot, Gone: p.gone}
}

// Conversations lists the declared conversations, in declaration
// order. After a part-way failure, the conversations listed in the
// previous cycle that the failed read did not declare follow, with
// their previous name and kind, so they stay included (see Errors in
// the package comment).
func (c *Connector) Conversations(context.Context) ([]ingest.Conversation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]ingest.Conversation(nil), c.listed...), nil
}

// Membership reports a declared conversation's current members, always
// complete. After a part-way failure it returns that report together
// with the failure; for a conversation listed only because the
// previous cycle listed it, it returns the zero report with the
// failure, so the membership rows stay unchanged rather than being set
// from a view the file may no longer match.
func (c *Connector) Membership(_ context.Context, conversationID string) (ingest.MembershipReport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.carried[conversationID] {
		return ingest.MembershipReport{}, c.failure
	}
	cs, ok := c.convs[conversationID]
	if !ok {
		return ingest.MembershipReport{}, ingest.NewError(ingest.ClassConversationUnavailable, "conversation is not declared")
	}
	rep := ingest.MembershipReport{Members: append([]string(nil), cs.members...), Complete: true}
	if c.failure != nil {
		return rep, c.failure
	}
	return rep, nil
}

// ChangedPosters returns the posters with queued reports, in queue
// order.
func (c *Connector) ChangedPosters(context.Context) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[string]bool, len(c.queue))
	var out []string
	for _, r := range c.queue {
		if !seen[r.ID] {
			seen[r.ID] = true
			out = append(out, r.ID)
		}
	}
	return out
}

// Posters reports the requested posters. Queued reports of requested
// posters come first, in file order, and leave the queue; every other
// requested poster with a poster record follows with its current
// state. A full refresh reports every poster with a poster record.
func (c *Connector) Posters(_ context.Context, req ingest.PosterRequest) ([]ingest.PosterReport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	want := make(map[string]bool, len(req.IDs))
	for _, id := range req.IDs {
		want[id] = true
	}
	var out []ingest.PosterReport
	reported := make(map[string]bool)
	rest := c.queue[:0]
	for _, r := range c.queue {
		if req.All || want[r.ID] {
			out = append(out, r)
			reported[r.ID] = true
		} else {
			rest = append(rest, r)
		}
	}
	c.queue = rest
	ids := req.IDs
	if req.All {
		ids = c.posterOrder
	}
	for _, id := range ids {
		if _, ok := c.posters[id]; ok && !reported[id] {
			reported[id] = true
			out = append(out, c.report(id))
		}
	}
	return out, nil
}

// Fetch returns the next page of a conversation's records after its
// cursor, up to the end of the cycle's read. For a conversation listed
// only because the previous cycle listed it (a part-way failure before
// its declaration), the read holds none of its records: Fetch returns
// the failure, so its cursor and backfill state stay as they are.
func (c *Connector) Fetch(_ context.Context, conversationID, cursor string) (ingest.FetchResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.f == nil {
		return ingest.FetchResult{}, ingest.NewError(ingest.ClassInternal, "fetch outside a cycle")
	}
	if c.carried[conversationID] {
		return ingest.FetchResult{}, c.failure
	}
	if _, ok := c.convs[conversationID]; !ok {
		return ingest.FetchResult{}, ingest.NewError(ingest.ClassConversationUnavailable, "conversation is not declared")
	}
	from := int64(0)
	if fp, ok := parseCursor(cursor); ok && fp.matches(c.f, c.size) {
		from = fp.offset
	}
	if from >= c.limit {
		// Nothing new up to the end of this cycle's read. A cursor
		// past it (the file was cut back to an earlier bad line) stays.
		next := cursor
		if from == c.limit {
			next = c.limitFP.cursor()
		}
		return ingest.FetchResult{Cursor: next, CaughtUp: true}, nil
	}
	entries := c.index[conversationID]
	i := sort.Search(len(entries), func(k int) bool { return entries[k].start >= from })
	var msgs []ingest.Message
	for ; i < len(entries) && len(msgs) < c.pageSize; i++ {
		m, err := c.message(conversationID, entries[i])
		if err != nil {
			return ingest.FetchResult{}, err
		}
		msgs = append(msgs, m)
	}
	if i < len(entries) {
		fp, err := fingerprintAt(c.f, entries[i-1].end)
		if err != nil {
			return ingest.FetchResult{}, unavailable("cannot read the file", err)
		}
		return ingest.FetchResult{Messages: msgs, Cursor: fp.cursor()}, nil
	}
	return ingest.FetchResult{Messages: msgs, Cursor: c.limitFP.cursor(), CaughtUp: true}, nil
}

// message re-reads one indexed record and maps it to a contract
// message.
func (c *Connector) message(conversationID string, e entry) (ingest.Message, error) {
	buf := make([]byte, e.end-e.start)
	if _, err := c.f.ReadAt(buf, e.start); err != nil {
		return ingest.Message{}, unavailable("cannot read the file", err)
	}
	rec, err := decodeRecord(trimEOL(buf))
	if err != nil {
		return ingest.Message{}, changed(err)
	}
	switch {
	case rec.Message != nil && rec.Message.ConversationID == conversationID:
		m := rec.Message
		return ingest.Message{
			Kind:           ingest.MessageNew,
			ConversationID: m.ConversationID,
			ID:             m.ID,
			AuthorID:       m.AuthorID,
			Timestamp:      m.Timestamp,
			Text:           m.Text,
			ThreadRootID:   m.ThreadRootID,
			MentionIDs:     m.MentionIDs,
			AuthorName:     e.authorName,
		}, nil
	case rec.Edit != nil && rec.Edit.ConversationID == conversationID:
		return ingest.Message{Kind: ingest.MessageEdit, ConversationID: conversationID, ID: rec.Edit.ID, Text: rec.Edit.Text}, nil
	case rec.Delete != nil && rec.Delete.ConversationID == conversationID:
		return ingest.Message{Kind: ingest.MessageDelete, ConversationID: conversationID, ID: rec.Delete.ID}, nil
	}
	return ingest.Message{}, changed(nil)
}

// EndCycle closes the file and returns the cycle's part-way failure,
// if any.
func (c *Connector) EndCycle(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeFile()
	if c.failure != nil {
		return c.failure
	}
	return nil
}

// ExternalID composes `<conversation-id>:<message-id>` (SR-1.3).
func (c *Connector) ExternalID(conversationID, messageID string) (string, error) {
	ext, err := ident.ExternalID(conversationID, messageID)
	if err != nil {
		return "", &ingest.Error{Class: ingest.ClassMalformedSource, Detail: ReasonInvalidID, Err: err}
	}
	return ext, nil
}

func (c *Connector) closeFile() {
	if c.f != nil {
		// Read-only file: a close error loses nothing.
		_ = c.f.Close()
		c.f = nil
	}
}

func unavailable(detail string, cause error) *ingest.Error {
	return &ingest.Error{Class: ingest.ClassSourceUnavailable, Detail: detail, Err: cause}
}

// changed is the error of a record that no longer reads as it did when
// it was indexed: the file changed during the cycle. The next cycle
// detects the change and re-reads the file.
func changed(cause error) *ingest.Error {
	return unavailable("the file changed during the cycle", cause)
}

// fingerprint identifies the file content before a position.
type fingerprint struct {
	offset int64
	hash   string
}

// fingerprintAt hashes the first headWindow bytes and the last
// tailWindow bytes before off.
func fingerprintAt(f io.ReaderAt, off int64) (fingerprint, error) {
	headLen := min(off, headWindow)
	tailStart := max(off-tailWindow, 0)
	head := make([]byte, headLen)
	tail := make([]byte, off-tailStart)
	if _, err := f.ReadAt(head, 0); err != nil && !(errors.Is(err, io.EOF) && headLen == 0) {
		return fingerprint{}, err
	}
	if _, err := f.ReadAt(tail, tailStart); err != nil && !(errors.Is(err, io.EOF) && len(tail) == 0) {
		return fingerprint{}, err
	}
	h := sha256.New()
	h.Write(head)
	h.Write([]byte{0})
	h.Write(tail)
	return fingerprint{offset: off, hash: hex.EncodeToString(h.Sum(nil)[:12])}, nil
}

// matches reports whether the file, of the given size, still has the
// fingerprinted content before the position.
func (fp fingerprint) matches(f io.ReaderAt, size int64) bool {
	if fp.hash == "" || fp.offset > size {
		return false
	}
	got, err := fingerprintAt(f, fp.offset)
	return err == nil && got == fp
}

func (fp fingerprint) cursor() string {
	return cursorPrefix + strconv.FormatInt(fp.offset, 10) + ":" + fp.hash
}

// parseCursor parses a cursor this connector returned. ok is false for
// the empty cursor and for any other string (read from the start).
func parseCursor(s string) (fingerprint, bool) {
	rest, ok := strings.CutPrefix(s, cursorPrefix)
	if !ok {
		return fingerprint{}, false
	}
	offStr, hash, ok := strings.Cut(rest, ":")
	if !ok || hash == "" {
		return fingerprint{}, false
	}
	off, err := strconv.ParseInt(offStr, 10, 64)
	if err != nil || off < 0 {
		return fingerprint{}, false
	}
	return fingerprint{offset: off, hash: hash}, true
}

// Package backlog generates the seeded drain backlog (SR-18.4, SR-20):
// by default 50,000 messages over 50 conversations, written into a
// test-owned state directory through recall's normal ingest path, so
// the embed and chunk work for every message is enqueued and left
// undrained for a resident `recall serve` to drain.
//
// Nothing of that size is ever committed: the backlog exists only in
// the state directory the caller names, and the caller removes it.
//
// # Determinism
//
// The same seed and sizes always produce the same conversations, the
// same messages and the same Summary.Digest, on any machine and any Go
// release (the generator uses its own SplitMix64, see rng.go). A
// different seed gives different content with the same counts.
//
// # Shape
//
// Conversations are Slack-shaped public channels with placeholder IDs
// (C0EXAMPLE01, ...) and a small author pool each (U0EXAMPLE01, ...).
// Messages go through the production Slack mapping (slack.MapNewMessage)
// into core's ingest sink, exactly as a backfill would write them. Gaps
// between messages are mostly short, with some borderline lulls (which
// the chunker escalates to its tier-2 LLM boundary decision) and some
// long pauses (confident chunk boundaries). Text is made of generated
// pseudo-words: no corpus text, no real names.
//
// # Extension points (Epic 13)
//
// Generation is split into NewPlan (pure, no I/O) and Plan.Write. Between
// the two a caller may edit the plan:
//
//   - the conversation set: Plan.Conversations may be extended,
//     trimmed or reordered (each conversation's messages come from its
//     own random stream keyed by Conversation.Index, so other
//     conversations do not change);
//   - authors: Conversation.Authors is the pool its messages are
//     attributed to;
//   - per-conversation attributes: Conversation.Attrs is free-form and
//     empty by default. It is folded into the digest, so a caller that
//     records membership there gets a digest that covers it.
//
// Membership itself is not implemented here.
package backlog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/store"
)

// Defaults are the SR-18.4 / SR-20 drain backlog size.
const (
	DefaultMessages                      = 50_000
	DefaultConversations                 = 50
	DefaultAuthorsPerConversation        = 8
	DefaultAuthorPool                    = 200
	DefaultSeed                   uint64 = 1
)

// Source is the item source every generated message carries. It is the
// production Slack source, because the messages go through the
// production Slack mapping.
const Source = slack.Source

// digestVersion is folded into every digest so a deliberate change to
// the generated shape changes every digest too.
const digestVersion = "recall-drain-backlog v1"

// baseTime is the timestamp every conversation's first gap starts from.
// Fixed so the backlog is independent of when it is generated.
var baseTime = time.Date(2026, time.January, 5, 9, 0, 0, 0, time.UTC)

// Params sizes the backlog. Zero values take the defaults above.
type Params struct {
	// Seed selects the content. Zero is a valid seed; DefaultSeed is
	// what the drain driver uses when none is given.
	Seed uint64

	// Messages is the total message count. Zero means DefaultMessages.
	Messages int

	// Conversations is the conversation count. Zero means
	// DefaultConversations. Messages are split as evenly as possible;
	// the first Messages%Conversations conversations get one extra.
	Conversations int

	// AuthorsPerConversation is the size of each conversation's author
	// pool. Zero means DefaultAuthorsPerConversation. Capped at
	// AuthorPool.
	AuthorsPerConversation int

	// AuthorPool is the number of distinct users the conversations draw
	// their authors from. Zero means DefaultAuthorPool.
	AuthorPool int
}

// withDefaults returns p with zero fields replaced by the defaults, or
// an error for a negative or inconsistent value.
func (p Params) withDefaults() (Params, error) {
	if p.Messages == 0 {
		p.Messages = DefaultMessages
	}
	if p.Conversations == 0 {
		p.Conversations = DefaultConversations
	}
	if p.AuthorsPerConversation == 0 {
		p.AuthorsPerConversation = DefaultAuthorsPerConversation
	}
	if p.AuthorPool == 0 {
		p.AuthorPool = DefaultAuthorPool
	}
	switch {
	case p.Messages < 0:
		return p, fmt.Errorf("backlog: Messages must not be negative, got %d", p.Messages)
	case p.Conversations < 0:
		return p, fmt.Errorf("backlog: Conversations must not be negative, got %d", p.Conversations)
	case p.AuthorsPerConversation < 0:
		return p, fmt.Errorf("backlog: AuthorsPerConversation must not be negative, got %d", p.AuthorsPerConversation)
	case p.AuthorPool < 0:
		return p, fmt.Errorf("backlog: AuthorPool must not be negative, got %d", p.AuthorPool)
	case p.Messages < p.Conversations:
		return p, fmt.Errorf("backlog: Messages (%d) must be at least Conversations (%d), so every conversation gets a message",
			p.Messages, p.Conversations)
	}
	if p.AuthorsPerConversation > p.AuthorPool {
		p.AuthorsPerConversation = p.AuthorPool
	}
	return p, nil
}

// Conversation is one generated conversation (a Slack channel).
type Conversation struct {
	// Index keys the conversation's random stream. Unique in a plan.
	Index int
	// ID is the conversation's scope: a placeholder Slack channel ID.
	ID string
	// Name is the channel name recorded in each item's metadata.
	Name string
	// Kind is the channel kind; public by default. A DM kind is
	// refused at write time, because recall never ingests DMs.
	Kind slack.ChannelKind
	// Authors is the pool this conversation's messages are attributed
	// to. Must be non-empty.
	Authors []string
	// Messages is how many messages this conversation gets.
	Messages int
	// Attrs holds per-conversation attributes for extensions. Empty by
	// default; folded into the digest in key order.
	Attrs map[string]string
}

// Plan is a generated backlog before it is written. NewPlan builds it
// with no I/O; callers may edit Conversations before calling Write.
type Plan struct {
	// Seed is the seed the plan was built from.
	Seed uint64
	// Conversations is the conversation set, in write order.
	Conversations []Conversation
}

// NewPlan builds the deterministic plan for p.
func NewPlan(p Params) (*Plan, error) {
	p, err := p.withDefaults()
	if err != nil {
		return nil, err
	}
	r := newRNG(p.Seed, 0)
	pool := make([]string, p.AuthorPool)
	for i := range pool {
		pool[i] = placeholderID("U0EXAMPLE", i+1, p.AuthorPool)
	}

	plan := &Plan{Seed: p.Seed, Conversations: make([]Conversation, p.Conversations)}
	per, extra := p.Messages/p.Conversations, p.Messages%p.Conversations
	for i := range plan.Conversations {
		n := per
		if i < extra {
			n++
		}
		plan.Conversations[i] = Conversation{
			Index:    i,
			ID:       placeholderID("C0EXAMPLE", i+1, p.Conversations),
			Name:     placeholderID("drain-", i+1, p.Conversations),
			Kind:     slack.KindPublicChannel,
			Authors:  pickAuthors(r, pool, p.AuthorsPerConversation),
			Messages: n,
			Attrs:    map[string]string{},
		}
	}
	return plan, nil
}

// placeholderID returns prefix followed by n zero-padded to the width
// of max (at least two digits), e.g. C0EXAMPLE01.
func placeholderID(prefix string, n, max int) string {
	width := len(strconv.Itoa(max))
	if width < 2 {
		width = 2
	}
	return fmt.Sprintf("%s%0*d", prefix, width, n)
}

// pickAuthors draws k distinct entries of pool with a partial
// Fisher-Yates shuffle on a copy, in draw order.
func pickAuthors(r *rng, pool []string, k int) []string {
	cp := append([]string(nil), pool...)
	for i := 0; i < k; i++ {
		j := i + r.intn(len(cp)-i)
		cp[i], cp[j] = cp[j], cp[i]
	}
	return cp[:k:k]
}

// MessageCount is the total number of messages the plan writes.
func (pl *Plan) MessageCount() int {
	n := 0
	for _, c := range pl.Conversations {
		n += c.Messages
	}
	return n
}

// Each calls fn once per generated message, conversation by
// conversation in plan order and oldest first within a conversation.
// ev is the ingest.Event the production Slack mapping produced; it is
// always a new-item event. No I/O.
func (pl *Plan) Each(fn func(c *Conversation, ev ingest.Event) error) error {
	if err := pl.validate(); err != nil {
		return err
	}
	for ci := range pl.Conversations {
		c := &pl.Conversations[ci]
		ch := slack.Channel{ID: c.ID, Name: c.Name, Kind: c.Kind}
		r := newRNG(pl.Seed, uint64(c.Index)+1)
		t := baseTime
		prev := ""
		for i := 0; i < c.Messages; i++ {
			t = t.Add(nextGap(r))
			author := c.Authors[r.intn(len(c.Authors))]
			if prev != "" && r.percent() < 30 {
				author = prev // same-author runs, as in real chat
			}
			prev = author
			msg := slack.Message{
				Type: "message",
				User: author,
				Text: messageText(r),
				Ts:   fmt.Sprintf("%d.%06d", t.Unix(), r.intn(1_000_000)),
			}
			ev, ok, err := slack.MapNewMessage(ch, msg)
			if err != nil {
				return fmt.Errorf("backlog: map message %d of %s: %w", i, c.ID, err)
			}
			if !ok || ev.NewItem == nil {
				return fmt.Errorf("backlog: the Slack mapping skipped message %d of %s", i, c.ID)
			}
			if err := fn(c, ev); err != nil {
				return err
			}
		}
	}
	return nil
}

// validate rejects a plan an extension edited into an unusable shape.
func (pl *Plan) validate() error {
	seenIdx := map[int]bool{}
	seenID := map[string]bool{}
	for _, c := range pl.Conversations {
		switch {
		case seenIdx[c.Index]:
			return fmt.Errorf("backlog: conversation index %d appears twice", c.Index)
		case c.Index < 0:
			return fmt.Errorf("backlog: conversation %s has a negative index", c.ID)
		case c.ID == "" || seenID[c.ID]:
			return fmt.Errorf("backlog: conversation ID %q is empty or appears twice", c.ID)
		case c.Kind.IsDM():
			return fmt.Errorf("backlog: conversation %s is a DM; recall never ingests DMs", c.ID)
		case c.Messages < 0:
			return fmt.Errorf("backlog: conversation %s has a negative message count", c.ID)
		case c.Messages > 0 && len(c.Authors) == 0:
			return fmt.Errorf("backlog: conversation %s has messages but no authors", c.ID)
		}
		seenIdx[c.Index] = true
		seenID[c.ID] = true
	}
	return nil
}

// nextGap draws the time between two messages of one conversation:
// mostly a live exchange, sometimes a lull in the band the chunker
// escalates to its LLM boundary decision, sometimes a pause long enough
// to be a confident boundary. Always at least one second, so every
// message in a conversation has a distinct timestamp.
func nextGap(r *rng) time.Duration {
	var secs int
	switch p := r.percent(); {
	case p < 70:
		secs = r.between(5, 180)
	case p < 85:
		secs = r.between(180, 600)
	case p < 93:
		secs = r.between(600, 1800)
	default:
		secs = r.between(1800, 4*3600)
	}
	return time.Duration(secs) * time.Second
}

// syllables build the pseudo-words of generated text: pronounceable,
// meaningless, and unlike any corpus text.
var syllables = []string{
	"ba", "de", "fi", "go", "ku", "la", "me", "ni", "po", "ru",
	"sa", "te", "vi", "wo", "zu", "ar", "en", "il", "on", "ur",
}

// messageText draws one message body of 6 to 40 pseudo-words.
func messageText(r *rng) string {
	n := r.between(6, 41)
	words := make([]string, n)
	for i := range words {
		var b strings.Builder
		for s := r.between(1, 4); s > 0; s-- {
			b.WriteString(syllables[r.intn(len(syllables))])
		}
		words[i] = b.String()
	}
	return strings.Join(words, " ")
}

// Summary describes a generated backlog. Two runs with one seed and
// one size report equal Summaries apart from StateDir.
type Summary struct {
	// Seed is the plan's seed.
	Seed uint64
	// Messages and Conversations count what was generated (and, for
	// Write, ingested): conversations with at least one message count.
	Messages      int
	Conversations int
	// Digest is "sha256:<hex>" over the plan and every generated
	// message (source, external ID, scope, timestamp, author, text,
	// metadata), in generation order.
	Digest string
	// PendingEmbed and PendingChunk are the pending rows of each kind
	// read back from the state directory after Write. Zero for Digest.
	PendingEmbed int
	PendingChunk int
	// StateDir is the absolute state directory Write wrote into. Empty
	// for Digest.
	StateDir string
}

// Digest computes the plan's Summary without writing anything.
func (pl *Plan) Digest() (Summary, error) {
	d := newDigester(pl)
	if err := pl.Each(func(c *Conversation, ev ingest.Event) error {
		d.add(c, ev)
		return nil
	}); err != nil {
		return Summary{}, err
	}
	return d.summary(), nil
}

// WriteOptions configures Plan.Write.
type WriteOptions struct {
	// EmbeddingModelID is written as embedding_model in the state
	// directory's model_config.yaml. It must be the model ID the
	// embedder serving the drain reports (for the live run, the
	// supervisor's embedder.model_id). Required.
	EmbeddingModelID string
}

// Write writes the plan into stateDir: model_config.yaml naming
// opts.EmbeddingModelID, then every message through core's ingest sink,
// which enqueues one embed row and one chunk row per message. Nothing
// is drained.
//
// stateDir must not be, contain or lie inside a production state
// directory (see LookupProduction). It must be absent (its parent must
// exist; Write creates it) or an empty directory. The caller owns it
// and removes it.
func (pl *Plan) Write(ctx context.Context, stateDir string, opts WriteOptions) (Summary, error) {
	modelID := strings.TrimSpace(opts.EmbeddingModelID)
	if modelID == "" || strings.ContainsAny(modelID, "\n\r") {
		return Summary{}, fmt.Errorf("backlog: EmbeddingModelID must be a non-empty single line, got %q", opts.EmbeddingModelID)
	}
	if err := pl.validate(); err != nil {
		return Summary{}, err
	}
	dir, err := prepareTarget(stateDir)
	if err != nil {
		return Summary{}, err
	}

	body := "embedding_model: " + strconv.Quote(modelID) + "\n"
	if err := os.WriteFile(config.ModelConfigPath(dir), []byte(body), 0o600); err != nil {
		return Summary{}, fmt.Errorf("backlog: write model_config.yaml: %w", err)
	}

	s, err := store.Open(dir)
	if err != nil {
		return Summary{}, fmt.Errorf("backlog: open store: %w", err)
	}
	defer func() { _ = s.Close() }()

	sink := core.NewIngestSink(s)
	d := newDigester(pl)
	if err := pl.Each(func(c *Conversation, ev ingest.Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := sink.Emit(ctx, ev); err != nil {
			return fmt.Errorf("backlog: ingest %s: %w", ev.NewItem.ExternalID, err)
		}
		d.add(c, ev)
		return nil
	}); err != nil {
		return Summary{}, err
	}

	sum := d.summary()
	sum.StateDir = dir
	embed, err := s.CountPending(ctx, coretype.PendingEmbed)
	if err != nil {
		return Summary{}, fmt.Errorf("backlog: count pending embed rows: %w", err)
	}
	chunk, err := s.CountPending(ctx, coretype.PendingChunk)
	if err != nil {
		return Summary{}, fmt.Errorf("backlog: count pending chunk rows: %w", err)
	}
	sum.PendingEmbed, sum.PendingChunk = embed.Pending, chunk.Pending
	if err := s.Close(); err != nil {
		return Summary{}, fmt.Errorf("backlog: close store: %w", err)
	}
	return sum, nil
}

// Generate is NewPlan followed by Write.
func Generate(ctx context.Context, stateDir string, p Params, opts WriteOptions) (Summary, error) {
	plan, err := NewPlan(p)
	if err != nil {
		return Summary{}, err
	}
	return plan.Write(ctx, stateDir, opts)
}

// prepareTarget applies Write's target rules and returns the absolute
// state directory, creating it when absent.
func prepareTarget(stateDir string) (string, error) {
	if stateDir == "" {
		return "", errors.New("backlog: a state directory is required")
	}
	dir, err := filepath.Abs(stateDir)
	if err != nil {
		return "", fmt.Errorf("backlog: resolve %s: %w", stateDir, err)
	}
	prod, err := LookupProduction()
	if err != nil {
		return "", fmt.Errorf("backlog: %w", err)
	}
	if err := prod.RefuseStateDir(dir); err != nil {
		return "", fmt.Errorf("backlog: %w", err)
	}
	info, err := os.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := os.Mkdir(dir, 0o755); err != nil {
			return "", fmt.Errorf("backlog: create state directory: %w", err)
		}
		return dir, nil
	case err != nil:
		return "", fmt.Errorf("backlog: stat %s: %w", dir, err)
	case !info.IsDir():
		return "", fmt.Errorf("backlog: refusing %s: not a directory", dir)
	}
	f, err := os.Open(dir)
	if err != nil {
		return "", fmt.Errorf("backlog: open %s: %w", dir, err)
	}
	defer f.Close()
	if _, err := f.Readdirnames(1); !errors.Is(err, io.EOF) {
		if err == nil {
			return "", fmt.Errorf("backlog: refusing %s: the directory is not empty", dir)
		}
		return "", fmt.Errorf("backlog: read %s: %w", dir, err)
	}
	return dir, nil
}

// digester accumulates the Summary for one pass over a plan.
type digester struct {
	h     hash.Hash
	seed  uint64
	msgs  int
	convs map[string]bool
}

func newDigester(pl *Plan) *digester {
	d := &digester{h: sha256.New(), seed: pl.Seed, convs: map[string]bool{}}
	fmt.Fprintf(d.h, "%s\nseed\t%d\n", digestVersion, pl.Seed)
	for _, c := range pl.Conversations {
		keys := make([]string, 0, len(c.Attrs))
		for k := range c.Attrs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		attrs := make([]string, len(keys))
		for i, k := range keys {
			attrs[i] = strconv.Quote(k) + "=" + strconv.Quote(c.Attrs[k])
		}
		fmt.Fprintf(d.h, "conv\t%d\t%q\t%q\t%q\t%q\t%d\t%s\n",
			c.Index, c.ID, c.Name, c.Kind, strings.Join(c.Authors, ","), c.Messages, strings.Join(attrs, ";"))
	}
	return d
}

func (d *digester) add(c *Conversation, ev ingest.Event) {
	n := ev.NewItem
	fmt.Fprintf(d.h, "msg\t%q\t%q\t%q\t%d\t%q\t%q\t%q\n",
		n.Source, n.ExternalID, n.Scope, n.Timestamp.UnixNano(), n.Author, n.Text, n.MetadataJSON)
	d.msgs++
	d.convs[c.ID] = true
}

func (d *digester) summary() Summary {
	return Summary{
		Seed:          d.seed,
		Messages:      d.msgs,
		Conversations: len(d.convs),
		Digest:        "sha256:" + hex.EncodeToString(d.h.Sum(nil)),
	}
}

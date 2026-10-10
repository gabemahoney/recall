package backlog

// The connector shape (Epic 13, SR-18.4, SR-20): the corpus of the
// visibility-overhead measurement, by default 50,000 messages over 50
// conversations with one designated caller who is a member of exactly
// 10 of them.
//
// # What a connector plan holds
//
//   - every conversation is a conversation of one placeholder connector
//     instance (Params.Instance, default DefaultInstance): its items
//     carry source = the instance and scope = the conversation's native
//     ID, exactly as the connector message path stores them;
//   - the posters are bots (bot flag true, gone false), each with a
//     placeholder name: the author pool (U0EXAMPLE001, ...) and the
//     designated caller (U0EXAMPLE000, the pool prefix numbered 0), who
//     posts nothing;
//   - every conversation has a complete membership snapshot: its author
//     pool, plus the caller in exactly Params.CallerConversations
//     conversations, chosen from the seed on a stream of their own;
//   - messages use the legacy shape's draws (gaps, authors, text), so
//     the two shapes share timing and text statistics; each message's
//     native ID is its Slack-style timestamp, unique in its
//     conversation, and its external ID is ident.ExternalID of the
//     conversation and message IDs.
//
// # Writing (Plan.Write)
//
// Everything goes through the connector core and the store's own write
// APIs, never through SQL of its own:
//
//  1. model_config.yaml names WriteOptions.EmbeddingModelID, the model
//     the live embedder serves; connectors.yaml declares the instance
//     (kind jsonl, enabled false, so a serve over the directory never
//     cycles it); visibility.yaml is empty, so every visibility default
//     applies (enforce true, membership_max_age 15m);
//  2. startup's model routing (startup.DecideStartup) records the model
//     as the database's active embedding model, as a first `recall
//     serve` would;
//  3. through one core.ConnectorInstance on a fixed clock
//     (WriteOptions.ObservedAt): the conversations are synced (all
//     included), the poster reports applied, one complete membership
//     report applied per conversation, and every message applied with
//     ApplyMessage, which enqueues its chunk and embed rows;
//  4. per conversation, every span of two or more messages becomes a
//     chunk through store.WriteChunk (chunk text, FTS row and vector in
//     one transaction). Spans follow the tier-1 chunker's confident
//     rules with no tier-2 resolver (internal/worker): a new span starts
//     after a gap over ChunkTimeGapThreshold, at an author change after
//     a run of ChunkAuthorMonologueRunLen or more, and at an author
//     change after a gap of ChunkBorderlineGapThreshold or more (the
//     borderline case, which splits when no resolver is wired);
//  5. the queue is drained the way the workers drain it: each embed row
//     is claimed, its item's vector written with store.WriteEmbedding,
//     and the row completed; each chunk row is claimed and completed
//     (its conversation is already chunked); each summary row is
//     claimed, its chunk's topic summary written with
//     store.UpdateChunkTopicSummary, and the row completed. No row is
//     left pending, so nothing needs the embedding or chunking sidecar.
//
// Vectors are synthesized: a deterministic unit vector of
// store.EmbeddingDim floats per item (keyed by its external ID) and per
// chunk (keyed by its conversation and span), from the plan's seed. They
// have the live model's dimension, so every leg of every query mode
// (item and chunk, lexical and semantic) runs over real rows, while only
// query text is ever embedded live. Their similarity to a query is
// meaningless; only the work a query does over them is measured.
//
// Write then checks what it wrote: every conversation's snapshot is
// complete and successful at ObservedAt, and the caller's fresh current
// memberships at ObservedAt (store.FreshCurrentMemberships, the read the
// caller gate makes) are exactly the plan's caller conversations.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// Shape is what a plan generates.
type Shape string

const (
	// ShapeLegacy is the drain backlog: Slack-shaped legacy items with
	// their embed and chunk work left pending.
	ShapeLegacy Shape = ""
	// ShapeConnector is the visibility-overhead corpus: connector items
	// of one instance, bot posters, complete membership snapshots and a
	// designated caller, written query-ready with synthetic vectors.
	ShapeConnector Shape = "connector"
)

// Connector shape defaults.
const (
	// DefaultInstance is the placeholder connector instance.
	DefaultInstance = "work"
	// DefaultCallerConversations is how many conversations the
	// designated caller is a member of (SR-20).
	DefaultCallerConversations = 10
)

// DefaultObservedAt is the connector clock's time when
// WriteOptions.ObservedAt is zero. Fixed, so a written corpus is
// independent of when it was written.
var DefaultObservedAt = time.Date(2026, time.March, 2, 9, 0, 0, 0, time.UTC)

// connectorDigestVersion is folded into every connector digest, so a
// deliberate change to the connector shape changes every digest.
const connectorDigestVersion = "recall-visibility-corpus v1"

// vectorScheme names the synthetic-vector construction; folded into
// the digest with the dimension.
const vectorScheme = "splitmix64-unit-v1"

// callerStream is the random stream the caller's conversations are drawn
// from. Conversation streams are their index + 1 and the plan stream is
// 0, so no conversation count reaches it.
const callerStream = 1 << 40

// The prefixes of the placeholder names. Posters are named from them
// and their number, never from corpus text.
const (
	botNamePrefix = "drain-bot-"
	callerName    = "drain-caller-bot"
	authorPrefix  = "U0EXAMPLE"
)

// ConnectorPlan is a connector plan's plan-wide data.
type ConnectorPlan struct {
	// Instance is the connector instance: every item's source.
	Instance string
	// Caller is the designated caller's native poster ID.
	Caller string
	// Posters are every poster the plan reports, the caller first.
	Posters []Poster
}

// Poster is one reported poster.
type Poster struct {
	// ID is the native poster ID.
	ID string
	// Name is the reported current name.
	Name string
	// IsBot is the reported bot flag.
	IsBot bool
}

// ConnectorMessage is one generated connector message.
type ConnectorMessage struct {
	// ExternalID is the item's external ID: ident.ExternalID of the
	// conversation and message IDs.
	ExternalID string
	// Message is the new-message emission (ingest.MessageNew).
	Message ingest.Message
	// Span is the message's chunk span in its conversation, from 0.
	// Consecutive messages with one Span form one span; a span of two
	// or more messages is written as a chunk.
	Span int
}

// connectorDefaults fills the connector fields of an already defaulted
// legacy Params and checks them.
func (p Params) connectorDefaults() (Params, error) {
	if p.Instance == "" {
		p.Instance = DefaultInstance
	}
	if p.CallerConversations == 0 {
		p.CallerConversations = DefaultCallerConversations
	}
	if err := ident.ValidateInstanceName(p.Instance); err != nil {
		return p, fmt.Errorf("backlog: Instance: %w", err)
	}
	switch {
	case p.CallerConversations < 0:
		return p, fmt.Errorf("backlog: CallerConversations must not be negative, got %d", p.CallerConversations)
	case p.CallerConversations > p.Conversations:
		return p, fmt.Errorf("backlog: CallerConversations (%d) must not exceed Conversations (%d)",
			p.CallerConversations, p.Conversations)
	}
	return p, nil
}

// planConnector adds the connector shape to a plan NewPlan built: the
// posters, the caller and every conversation's members.
func planConnector(plan *Plan, p Params, pool []string) {
	caller := placeholderID(authorPrefix, 0, p.AuthorPool)

	// The caller's conversations: a partial Fisher-Yates draw of
	// conversation positions on the caller's own stream.
	r := newRNG(p.Seed, callerStream)
	idx := make([]int, len(plan.Conversations))
	for i := range idx {
		idx[i] = i
	}
	for i := 0; i < p.CallerConversations; i++ {
		j := i + r.intn(len(idx)-i)
		idx[i], idx[j] = idx[j], idx[i]
	}
	member := make(map[int]bool, p.CallerConversations)
	for _, i := range idx[:p.CallerConversations] {
		member[i] = true
	}

	for i := range plan.Conversations {
		c := &plan.Conversations[i]
		members := append([]string(nil), c.Authors...)
		if member[i] {
			members = append(members, caller)
		}
		sort.Strings(members)
		c.Members = slices.Compact(members)
	}

	posters := make([]Poster, 0, len(pool)+1)
	posters = append(posters, Poster{ID: caller, Name: callerName, IsBot: true})
	for i, id := range pool {
		posters = append(posters, Poster{ID: id, Name: placeholderID(botNamePrefix, i+1, len(pool)), IsBot: true})
	}
	plan.Connector = &ConnectorPlan{Instance: p.Instance, Caller: caller, Posters: posters}
}

// validateConnector rejects a connector plan an extension edited into
// an unusable shape.
func (pl *Plan) validateConnector() error {
	cp := pl.Connector
	if err := ident.ValidateInstanceName(cp.Instance); err != nil {
		return fmt.Errorf("backlog: connector instance: %w", err)
	}
	if err := pl.validateConversations(); err != nil {
		return err
	}
	posters := make(map[string]bool, len(cp.Posters))
	for _, p := range cp.Posters {
		if _, err := ident.PosterID(cp.Instance, p.ID); err != nil {
			return fmt.Errorf("backlog: poster ID %q: %w", p.ID, err)
		}
		if posters[p.ID] {
			return fmt.Errorf("backlog: poster %s appears twice", p.ID)
		}
		posters[p.ID] = true
	}
	if !posters[cp.Caller] {
		return fmt.Errorf("backlog: the caller %q is not a reported poster", cp.Caller)
	}
	for _, c := range pl.Conversations {
		if err := ident.ValidateComposableNative(c.ID); err != nil {
			return fmt.Errorf("backlog: conversation ID %q: %w", c.ID, err)
		}
		if _, err := connectorKind(c.Kind); err != nil {
			return err
		}
		for _, a := range c.Authors {
			if !posters[a] {
				return fmt.Errorf("backlog: author %s of %s is not a reported poster", a, c.ID)
			}
		}
		for i, m := range c.Members {
			if !posters[m] {
				return fmt.Errorf("backlog: member %s of %s is not a reported poster", m, c.ID)
			}
			if i > 0 && c.Members[i-1] >= m {
				return fmt.Errorf("backlog: the members of %s are not strictly ascending", c.ID)
			}
		}
	}
	return nil
}

// connectorKind maps a plan conversation's kind onto the connector
// conversation kind. Only channels are generated.
func connectorKind(k slack.ChannelKind) (ingest.ConversationKind, error) {
	switch k {
	case slack.KindPublicChannel:
		return ingest.ConversationPublicChannel, nil
	case slack.KindPrivateChannel:
		return ingest.ConversationPrivateChannel, nil
	}
	return "", fmt.Errorf("backlog: conversation kind %q is not generated in the connector shape", k)
}

// CallerConversationIDs returns the native IDs of the conversations the
// designated caller is a member of, ascending. Nil for a legacy plan.
func (pl *Plan) CallerConversationIDs() []string {
	if pl.Connector == nil {
		return nil
	}
	var out []string
	for _, c := range pl.Conversations {
		if _, ok := slices.BinarySearch(c.Members, pl.Connector.Caller); ok {
			out = append(out, c.ID)
		}
	}
	sort.Strings(out)
	return out
}

// CallerPosterID returns the designated caller's poster ID
// ("<instance>:<native ID>"), or "" for a legacy plan.
func (pl *Plan) CallerPosterID() string {
	if pl.Connector == nil {
		return ""
	}
	pid, err := ident.PosterID(pl.Connector.Instance, pl.Connector.Caller)
	if err != nil {
		return ""
	}
	return pid
}

// EachConnectorMessage calls fn once per generated message of a
// connector plan, conversation by conversation in plan order and oldest
// first within a conversation. No I/O.
func (pl *Plan) EachConnectorMessage(fn func(c *Conversation, m ConnectorMessage) error) error {
	if pl.Connector == nil {
		return errors.New("backlog: EachConnectorMessage walks the connector shape; use Each for a legacy plan")
	}
	if err := pl.validateConnector(); err != nil {
		return err
	}
	names := make(map[string]string, len(pl.Connector.Posters))
	for _, p := range pl.Connector.Posters {
		names[p.ID] = p.Name
	}
	for ci := range pl.Conversations {
		c := &pl.Conversations[ci]
		var (
			prev    drawnMessage
			span    int
			runLen  int
			started bool
		)
		if err := pl.drawMessages(c, func(d drawnMessage) error {
			if started {
				gap := d.Time.Sub(prev.Time)
				switched := d.Author != prev.Author
				if gap > worker.ChunkTimeGapThreshold ||
					(switched && runLen >= worker.ChunkAuthorMonologueRunLen) ||
					(switched && gap >= worker.ChunkBorderlineGapThreshold) {
					span++
				}
				if switched {
					runLen = 1
				} else {
					runLen++
				}
			} else {
				runLen = 1
				started = true
			}
			prev = d
			ext, err := ident.ExternalID(c.ID, d.Ts)
			if err != nil {
				return fmt.Errorf("backlog: external ID of message %d of %s: %w", d.Index, c.ID, err)
			}
			return fn(c, ConnectorMessage{
				ExternalID: ext,
				Message: ingest.Message{
					Kind:           ingest.MessageNew,
					ConversationID: c.ID,
					ID:             d.Ts,
					AuthorID:       d.Author,
					Timestamp:      d.Time,
					Text:           d.Text,
					AuthorName:     names[d.Author],
				},
				Span: span,
			})
		}); err != nil {
			return err
		}
	}
	return nil
}

// QueryTexts returns n distinct query texts for a connector plan, drawn
// from the seed: each is one or two consecutive words of a message in
// one of the caller's conversations, so a lexical query finds at least
// one item the caller may see (and so at least as many under the open
// decision). No I/O. An error for a legacy plan, n < 1, a caller who is
// a member of nothing, or when n distinct texts cannot be drawn.
func (pl *Plan) QueryTexts(n int) ([]string, error) {
	if pl.Connector == nil {
		return nil, errors.New("backlog: QueryTexts needs a connector plan")
	}
	if n < 1 {
		return nil, fmt.Errorf("backlog: QueryTexts: n must be positive, got %d", n)
	}
	if err := pl.validateConnector(); err != nil {
		return nil, err
	}
	var convs []*Conversation
	for i := range pl.Conversations {
		c := &pl.Conversations[i]
		if _, ok := slices.BinarySearch(c.Members, pl.Connector.Caller); ok && c.Messages > 0 {
			convs = append(convs, c)
		}
	}
	if len(convs) == 0 {
		return nil, errors.New("backlog: QueryTexts: the caller is a member of no conversation with messages")
	}
	r := newRNG(pl.Seed, callerStream+1)
	seen := make(map[string]bool, n)
	out := make([]string, 0, n)
	for attempts := 0; len(out) < n; attempts++ {
		if attempts >= 100*n {
			return nil, fmt.Errorf("backlog: QueryTexts: drew only %d distinct texts of %d", len(out), n)
		}
		c := convs[r.intn(len(convs))]
		at := r.intn(c.Messages)
		words := r.between(1, 3)
		var text string
		if err := pl.drawMessages(c, func(d drawnMessage) error {
			if d.Index == at {
				text = d.Text
				return errStopDraw
			}
			return nil
		}); err != nil && !errors.Is(err, errStopDraw) {
			return nil, err
		}
		fields := strings.Fields(text)
		if len(fields) < words {
			continue
		}
		start := r.intn(len(fields) - words + 1)
		q := strings.Join(fields[start:start+words], " ")
		if seen[q] {
			continue
		}
		seen[q] = true
		out = append(out, q)
	}
	return out, nil
}

// errStopDraw ends a drawMessages walk early.
var errStopDraw = errors.New("backlog: stop")

// connectorDigester accumulates a connector plan's Summary.
type connectorDigester struct {
	h     hash.Hash
	msgs  int
	convs map[string]bool
}

// newConnectorDigester hashes the plan-wide part of a connector plan:
// its version, seed, instance, caller, vector scheme, posters and
// conversations (members included), and the caller's member set.
func newConnectorDigester(pl *Plan) (*connectorDigester, string) {
	cp := pl.Connector
	d := &connectorDigester{h: sha256.New(), convs: map[string]bool{}}
	fmt.Fprintf(d.h, "%s\nseed\t%d\ninstance\t%q\ncaller\t%q\nvectors\t%s\t%d\n",
		connectorDigestVersion, pl.Seed, cp.Instance, cp.Caller, vectorScheme, store.EmbeddingDim)
	for _, p := range cp.Posters {
		fmt.Fprintf(d.h, "poster\t%q\t%q\t%t\n", p.ID, p.Name, p.IsBot)
	}
	mh := sha256.New()
	fmt.Fprintf(mh, "%s membership\ncaller\t%q\n", connectorDigestVersion, cp.Caller)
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
		members := strings.Join(c.Members, ",")
		fmt.Fprintf(d.h, "conv\t%d\t%q\t%q\t%q\t%q\t%d\t%q\t%s\n",
			c.Index, c.ID, c.Name, c.Kind, strings.Join(c.Authors, ","), c.Messages, members, strings.Join(attrs, ";"))
		fmt.Fprintf(mh, "conv\t%q\t%q\n", c.ID, members)
	}
	callerConvs := strings.Join(pl.CallerConversationIDs(), ",")
	fmt.Fprintf(d.h, "caller-member-of\t%q\n", callerConvs)
	fmt.Fprintf(mh, "caller-member-of\t%q\n", callerConvs)
	return d, "sha256:" + hex.EncodeToString(mh.Sum(nil))
}

func (d *connectorDigester) add(c *Conversation, m ConnectorMessage) {
	msg := m.Message
	fmt.Fprintf(d.h, "msg\t%q\t%q\t%q\t%d\t%q\t%q\t%q\t%d\n",
		m.ExternalID, msg.ConversationID, msg.ID, msg.Timestamp.UnixNano(), msg.AuthorID, msg.AuthorName, msg.Text, m.Span)
	d.msgs++
	d.convs[c.ID] = true
}

// connectorDigest is Digest for a connector plan.
func (pl *Plan) connectorDigest() (Summary, error) {
	if err := pl.validateConnector(); err != nil {
		return Summary{}, err
	}
	d, membership := newConnectorDigester(pl)
	if err := pl.EachConnectorMessage(func(c *Conversation, m ConnectorMessage) error {
		d.add(c, m)
		return nil
	}); err != nil {
		return Summary{}, err
	}
	return Summary{
		Seed:                pl.Seed,
		Messages:            d.msgs,
		Conversations:       len(d.convs),
		Digest:              "sha256:" + hex.EncodeToString(d.h.Sum(nil)),
		Shape:               ShapeConnector,
		Instance:            pl.Connector.Instance,
		Posters:             len(pl.Connector.Posters),
		CallerPosterID:      pl.CallerPosterID(),
		CallerConversations: len(pl.CallerConversationIDs()),
		MembershipDigest:    membership,
	}, nil
}

// fixedClock is the connector core's clock while writing: every
// observation is at one instant.
type fixedClock time.Time

func (c fixedClock) Now() time.Time                       { return time.Time(c) }
func (c fixedClock) Sleep(context.Context, time.Duration) {}

// connectorSourceFileName is the JSONL source path connectors.yaml names
// for the instance. The instance is disabled, so the file is never read
// and never created.
const connectorSourceFileName = "connector-source.jsonl"

// writeConnector is Write for a connector plan. modelID is the trimmed,
// checked EmbeddingModelID; the plan is already validated.
func (pl *Plan) writeConnector(ctx context.Context, stateDir, modelID string, opts WriteOptions) (Summary, error) {
	cp := pl.Connector
	observedAt := opts.ObservedAt
	if observedAt.IsZero() {
		observedAt = DefaultObservedAt
	}
	observedAt = observedAt.UTC().Truncate(time.Second)

	// The summary (and every refusal it can raise) before any I/O.
	sum, err := pl.connectorDigest()
	if err != nil {
		return Summary{}, err
	}
	dir, err := prepareTarget(stateDir)
	if err != nil {
		return Summary{}, err
	}

	if err := writeConnectorConfig(dir, cp.Instance, modelID); err != nil {
		return Summary{}, err
	}

	s, err := store.Open(dir)
	if err != nil {
		return Summary{}, fmt.Errorf("backlog: open store: %w", err)
	}
	defer func() { _ = s.Close() }()

	// The active embedding model, recorded the way a first serve start
	// records it.
	decision, err := startup.DecideStartup(ctx, modelID, s, availability.NewUpgradeStateReader(s.DB()))
	if err != nil {
		return Summary{}, fmt.Errorf("backlog: record the active embedding model: %w", err)
	}
	if decision.Kind != startup.KindFirstRunInit {
		return Summary{}, fmt.Errorf("backlog: startup routing chose %s on a fresh database, want %s", decision.Kind, startup.KindFirstRunInit)
	}

	cc, err := core.NewConnectorCore(core.NewIngestSink(s), core.WithConnectorClock(fixedClock(observedAt)))
	if err != nil {
		return Summary{}, fmt.Errorf("backlog: connector core: %w", err)
	}
	ci, err := cc.Instance(cp.Instance)
	if err != nil {
		return Summary{}, fmt.Errorf("backlog: connector instance: %w", err)
	}
	if err := applyConnectorRecords(ctx, ci, pl); err != nil {
		return Summary{}, err
	}

	// The messages, remembering each conversation's external IDs and
	// spans in order for the chunk pass.
	type convMessages struct {
		ext   []string
		spans []int
	}
	byConv := make(map[string]*convMessages, len(pl.Conversations))
	if err := pl.EachConnectorMessage(func(c *Conversation, m ConnectorMessage) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		out, err := ci.ApplyMessage(ctx, m.ExternalID, m.Message)
		if err != nil {
			return fmt.Errorf("backlog: apply message %s: %w", m.ExternalID, err)
		}
		if out != core.MessageCreated {
			return fmt.Errorf("backlog: apply message %s: outcome %s, want %s", m.ExternalID, out, core.MessageCreated)
		}
		cm := byConv[c.ID]
		if cm == nil {
			cm = &convMessages{}
			byConv[c.ID] = cm
		}
		cm.ext = append(cm.ext, m.ExternalID)
		cm.spans = append(cm.spans, m.Span)
		return nil
	}); err != nil {
		return Summary{}, err
	}

	chunks := 0
	for _, c := range pl.Conversations {
		cm := byConv[c.ID]
		if cm == nil {
			continue
		}
		n, err := writeConversationChunks(ctx, s, pl.Seed, cp.Instance, c.ID, modelID, cm.ext, cm.spans)
		if err != nil {
			return Summary{}, err
		}
		chunks += n
	}

	if err := drainQueue(ctx, s, pl.Seed, modelID); err != nil {
		return Summary{}, err
	}
	if err := checkConnectorState(ctx, s, ci, pl, observedAt); err != nil {
		return Summary{}, err
	}

	sum.StateDir = dir
	sum.Chunks = chunks
	sum.ObservedAt = observedAt
	for _, k := range []struct {
		kind coretype.PendingKind
		dst  *int
	}{
		{coretype.PendingEmbed, &sum.PendingEmbed},
		{coretype.PendingChunk, &sum.PendingChunk},
		{coretype.PendingSummary, &sum.PendingSummary},
	} {
		pc, err := s.CountPending(ctx, k.kind)
		if err != nil {
			return Summary{}, fmt.Errorf("backlog: count pending %s rows: %w", k.kind, err)
		}
		*k.dst = pc.Pending + pc.InProgress
	}
	if err := s.Close(); err != nil {
		return Summary{}, fmt.Errorf("backlog: close store: %w", err)
	}
	return sum, nil
}

// writeConnectorConfig writes the state directory's recall config:
// model_config.yaml naming modelID, connectors.yaml declaring the
// instance (disabled), and an empty visibility.yaml (every default).
func writeConnectorConfig(dir, instance, modelID string) error {
	files := []struct {
		path, body string
	}{
		{config.ModelConfigPath(dir), "embedding_model: " + strconv.Quote(modelID) + "\n"},
		{config.ConnectorsConfigPath(dir), "instances:\n" +
			"  - name: " + strconv.Quote(instance) + "\n" +
			"    kind: " + config.ConnectorKindJSONL + "\n" +
			"    enabled: false\n" +
			"    path: " + strconv.Quote(filepath.Join(dir, connectorSourceFileName)) + "\n"},
		{config.VisibilityConfigPath(dir), ""},
	}
	for _, f := range files {
		if err := os.WriteFile(f.path, []byte(f.body), 0o600); err != nil {
			return fmt.Errorf("backlog: write %s: %w", filepath.Base(f.path), err)
		}
	}
	return nil
}

// applyConnectorRecords syncs the conversations, applies the poster
// reports and one complete membership report per conversation.
func applyConnectorRecords(ctx context.Context, ci *core.ConnectorInstance, pl *Plan) error {
	convs := make([]ingest.Conversation, 0, len(pl.Conversations))
	for _, c := range pl.Conversations {
		kind, err := connectorKind(c.Kind)
		if err != nil {
			return err
		}
		convs = append(convs, ingest.Conversation{ID: c.ID, Name: c.Name, Kind: kind})
	}
	if err := ci.SyncConversations(ctx, convs); err != nil {
		return fmt.Errorf("backlog: sync conversations: %w", err)
	}
	reports := make([]ingest.PosterReport, 0, len(pl.Connector.Posters))
	for _, p := range pl.Connector.Posters {
		reports = append(reports, ingest.PosterReport{
			ID:    p.ID,
			Name:  p.Name,
			IsBot: ingest.FlagOf(p.IsBot),
			Gone:  ingest.FlagFalse,
		})
	}
	if err := ci.ApplyPosterReports(ctx, reports); err != nil {
		return fmt.Errorf("backlog: apply poster reports: %w", err)
	}
	for _, c := range pl.Conversations {
		if _, err := ci.ApplyMembership(ctx, c.ID, ingest.MembershipReport{Members: c.Members, Complete: true}); err != nil {
			return fmt.Errorf("backlog: apply membership of %s: %w", c.ID, err)
		}
	}
	return nil
}

// writeConversationChunks writes one chunk per span of two or more
// messages of one conversation and returns how many it wrote. ext and
// spans are the conversation's external IDs and spans in message order,
// which is also the store's chronological order (timestamps strictly
// increase within a conversation).
func writeConversationChunks(ctx context.Context, s *store.Store, seed uint64, instance, convID, modelID string, ext []string, spans []int) (int, error) {
	// Read before the items, as the chunk worker does (WriteChunk skips a
	// chunk whose read predates a thread regroup).
	gen, err := s.ThreadGroupingGeneration(ctx, instance, convID)
	if err != nil {
		return 0, fmt.Errorf("backlog: thread grouping generation of %s: %w", convID, err)
	}
	items, err := s.ListItemsChronological(ctx, instance, convID)
	if err != nil {
		return 0, fmt.Errorf("backlog: list items of %s: %w", convID, err)
	}
	if len(items) != len(ext) {
		return 0, fmt.Errorf("backlog: %s holds %d items, want %d", convID, len(items), len(ext))
	}
	for i, it := range items {
		if it.ExternalID != ext[i] {
			return 0, fmt.Errorf("backlog: item %d of %s is %s, want %s", i, convID, it.ExternalID, ext[i])
		}
	}
	written := 0
	for start := 0; start < len(items); {
		end := start + 1
		for end < len(items) && spans[end] == spans[start] {
			end++
		}
		if end-start >= 2 {
			span := items[start:end]
			ids := make([]int64, len(span))
			texts := make([]string, len(span))
			metadata := make([]string, len(span))
			for i, it := range span {
				ids[i] = it.ID
				texts[i] = it.Text
				metadata[i] = it.MetadataJSON
			}
			_, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
				Source:                   instance,
				Scope:                    convID,
				ConstituentItemIDs:       ids,
				ConstituentTexts:         texts,
				ConstituentMetadata:      metadata,
				ThreadGroupingGeneration: gen,
				ChunkText:                strings.Join(texts, "\n"),
				TSStart:                  span[0].Timestamp,
				TSEnd:                    span[len(span)-1].Timestamp,
				ModelID:                  modelID,
				Vector:                   SyntheticVector(seed, "chunk", convID+"#"+strconv.Itoa(spans[start])),
			})
			if err != nil {
				return 0, fmt.Errorf("backlog: write chunk %d of %s: %w", spans[start], convID, err)
			}
			if skipped {
				return 0, fmt.Errorf("backlog: chunk %d of %s not written: an item changed after it was read", spans[start], convID)
			}
			written++
		}
		start = end
	}
	return written, nil
}

// drainQueue completes every embed, chunk and summary row the way the
// workers would, with synthetic vectors and summaries.
func drainQueue(ctx context.Context, s *store.Store, seed uint64, modelID string) error {
	drain := func(kind coretype.PendingKind, work func(store.PendingRow) error) error {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			row, ok, err := s.ClaimPending(ctx, kind, nil)
			if err != nil {
				return fmt.Errorf("backlog: claim %s row: %w", kind, err)
			}
			if !ok {
				return nil
			}
			if err := work(row); err != nil {
				return err
			}
			if err := s.CompletePending(ctx, row.ID); err != nil {
				return fmt.Errorf("backlog: complete %s row %d: %w", kind, row.ID, err)
			}
		}
	}
	if err := drain(coretype.PendingEmbed, func(row store.PendingRow) error {
		var p struct {
			Source     string `json:"source"`
			ExternalID string `json:"external_id"`
		}
		if err := json.Unmarshal([]byte(row.PayloadJSON), &p); err != nil {
			return fmt.Errorf("backlog: embed row %d payload: %w", row.ID, err)
		}
		it, err := s.LookupItemByExternalID(ctx, p.Source, p.ExternalID)
		if err != nil {
			return fmt.Errorf("backlog: embed row %d item: %w", row.ID, err)
		}
		skipped, err := s.WriteEmbedding(ctx, store.Embedding{
			ID:      it.ID,
			Kind:    store.EmbeddingKindItem,
			Source:  it.Source,
			Scope:   it.Scope,
			ModelID: modelID,
			Text:    it.Text,
			Vector:  SyntheticVector(seed, "item", it.ExternalID),
		})
		if err != nil {
			return fmt.Errorf("backlog: write the vector of %s: %w", it.ExternalID, err)
		}
		if skipped {
			return fmt.Errorf("backlog: the vector of %s not written: the item changed after it was read", it.ExternalID)
		}
		return nil
	}); err != nil {
		return err
	}
	// Every conversation is chunked already: a chunk row has nothing
	// left to do.
	if err := drain(coretype.PendingChunk, func(store.PendingRow) error { return nil }); err != nil {
		return err
	}
	return drain(coretype.PendingSummary, func(row store.PendingRow) error {
		var p struct {
			ChunkID int64 `json:"chunk_id"`
		}
		if err := json.Unmarshal([]byte(row.PayloadJSON), &p); err != nil || p.ChunkID <= 0 {
			return fmt.Errorf("backlog: summary row %d payload is malformed", row.ID)
		}
		if err := s.UpdateChunkTopicSummary(ctx, p.ChunkID, "synthetic topic "+strconv.FormatInt(p.ChunkID, 10)); err != nil {
			return fmt.Errorf("backlog: write the topic summary of chunk %d: %w", p.ChunkID, err)
		}
		return nil
	})
}

// checkConnectorState verifies the written corpus: no work is left in
// any queue, every conversation's snapshot is complete and successful
// at observedAt, and the caller's fresh current memberships are exactly
// the plan's caller conversations.
func checkConnectorState(ctx context.Context, s *store.Store, ci *core.ConnectorInstance, pl *Plan, observedAt time.Time) error {
	for _, kind := range []coretype.PendingKind{
		coretype.PendingEmbed, coretype.PendingChunk, coretype.PendingSummary,
		coretype.PendingEditPropagate, coretype.PendingDeletePropagate,
	} {
		pc, err := s.CountPending(ctx, kind)
		if err != nil {
			return fmt.Errorf("backlog: count pending %s rows: %w", kind, err)
		}
		if pc.Pending+pc.InProgress+pc.Failed != 0 {
			return fmt.Errorf("backlog: %s queue not drained: %+v", kind, pc)
		}
	}
	for _, c := range pl.Conversations {
		snap, ok, err := ci.MembershipSnapshot(ctx, c.ID)
		if err != nil {
			return fmt.Errorf("backlog: membership snapshot of %s: %w", c.ID, err)
		}
		if !ok || !snap.Complete || !snap.LastAttemptOK || !snap.LastSuccessfulAt.Equal(observedAt) {
			return fmt.Errorf("backlog: membership snapshot of %s is not complete and successful at %s: %+v", c.ID, observedAt, snap)
		}
	}
	callerID := pl.CallerPosterID()
	fresh, err := s.FreshCurrentMemberships(ctx, callerID, observedAt, config.DefaultMembershipMaxAge)
	if err != nil {
		return fmt.Errorf("backlog: fresh memberships of the caller: %w", err)
	}
	got := make([]string, 0, len(fresh))
	for _, m := range fresh {
		if m.Instance != pl.Connector.Instance {
			return fmt.Errorf("backlog: the caller is a member of a conversation of instance %q", m.Instance)
		}
		got = append(got, m.NativeID)
	}
	sort.Strings(got)
	if want := pl.CallerConversationIDs(); !slices.Equal(got, want) {
		return fmt.Errorf("backlog: the caller's fresh memberships are %v, want %v", got, want)
	}
	return nil
}

// SyntheticVector returns the deterministic unit vector of
// store.EmbeddingDim floats the connector shape writes for one key of
// one kind ("item": an external ID; "chunk": "<conversation>#<span>")
// under seed.
func SyntheticVector(seed uint64, kind, key string) []float32 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(kind))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key))
	r := newRNG(seed, h.Sum64())
	v := make([]float32, store.EmbeddingDim)
	var norm float64
	for i := range v {
		// 24 random bits mapped onto [-1, 1).
		x := float64(r.next()>>40)/float64(1<<23) - 1
		v[i] = float32(x)
		norm += x * x
	}
	if norm == 0 {
		v[0], norm = 1, 1
	}
	scale := 1 / math.Sqrt(norm)
	for i := range v {
		v[i] = float32(float64(v[i]) * scale)
	}
	return v
}

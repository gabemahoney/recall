package testkit

// Core-seeded owner-era state, reopened by the ordinary Reader harness. The
// historical cursors below are bytes from the old wire shape, never encoded by
// today's connector. Observations cover logical rows and active-model vectors;
// SeedChunk's unrelated other-model vector is deliberately outside that claim.

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

const (
	SlackCutoverSteadyCursor = `{"v":1,"steady":true,"hwm":"1767322445.000000"}`
	SlackCutoverWalkCursor   = `{"v":1,"walk":{"oldest":"0","before":"1767322445.000000","new_hwm":"1767322745.000000","track_since":"1764731045.000000"}}`
	SlackCutoverHWM          = "1767322445.000000"
	SlackCutoverWalkHWM      = "1767322745.000000"
	SlackCutoverEmptyReader  = SecretsTokenKey + "_fresh"
)

// SlackCutoverTraffic is the independent first carry-on-cycle request oracle at
// one message per page. The retained channel needs one poll and one rescan;
// the DM needs three poll pages and two rescan pages after its new post. The marked late reply needs
// one fetch in addition to its normal rescan. The unfinished walk needs only its
// two old roots, in two pages. The public channel has 30 history entries and five
// threads with 1,1,1,3,4 replies (including deliberately skipped replies).
var SlackCutoverTraffic = []struct {
	Reader, Conversation string
	History, Replies     int
}{
	{SecretsTokenKey, fakeslack.CutoverSteadyChannel, 2, 2},
	{SecretsTokenKey, fakeslack.DMBotPublic, 5, 1},
	{SecretsTokenKeyOther, fakeslack.CutoverWalkChannel, 2, 0},
	{SecretsTokenKey, fakeslack.ChannelPublic, 30, 10},
	{SecretsTokenKeyOther, fakeslack.ChannelPrivate, 3, 1},
	{SecretsTokenKeyOther, fakeslack.DMBotPrivate, 1, 0},
	{SecretsTokenKey, fakeslack.DMNonBot, 1, 0},
	{"", fakeslack.DMBotToBot, 1, 0},
	{"", fakeslack.GroupDMBots, 1, 0},
}

// SlackCutoverReaders returns configuration choices over the same populations.
// Empty selects the DM roster; "foreign" and "no-overlap" exercise refusal.
func SlackCutoverReaders(choice string) []SlackReaderOptions {
	switch choice {
	case "foreign":
		return []SlackReaderOptions{{Key: SecretsTokenKey, UserID: fakeslack.BotWorkspaceUser, TeamID: fakeslack.BotTeamID}}
	case "no-overlap":
		return []SlackReaderOptions{{Key: SecretsTokenKey, UserID: SlackDMRosterZero.Native}}
	case "":
		return SlackDMRosterReaders()
	default:
		panic("unknown cutover Reader choice")
	}
}

// SlackCutoverFixture owns the seed and its expected sets. Open reopens it once;
// subsequent restarts use Handle.Slack.Restart[WithInstance]. Fake membership,
// listing and credential controls are available through Handle.Slack.Fake.
// Baseline and Observations contain no credentials. Readers may be chosen before
// Open; validated prebinding uses Handle.Slack.Instance().BindTenant before Cycle.
type SlackCutoverFixture struct {
	StateDir                      string
	Clock                         *TestClock
	Handle                        *Handle
	Legacy, Retained, Purged, New []string
	Cursors                       map[string]string
	Baseline                      SlackCutoverSnapshot
	Chunks                        map[string]int64
	Scenario                      fakeslack.Scenario
	NewItems                      map[string]int
}

// SlackCutoverSnapshot separates progress from the complete stored item values
// (including annotations), selected chunks, active vectors and poster identities.
// Membership refreshes may update snapshot dates even while message ingest is gated.
type SlackCutoverSnapshot struct {
	Conversations map[string]core.ConnectorConversation
	Progress      map[string]core.ConnectorIngestState
	Marks         map[string][]ingest.ThreadMark
	Items         map[string][]coretype.Item
	Chunks        map[string]*coretype.Chunk
	Vectors       map[int64]bool
	ChunkVectors  map[string]bool
	Annotations   map[int64]int
	Posters       []string
}

// SeedSlackCutover writes only through core and the shared chunk/vector helpers.
// It closes the seed store without ever constructing a Reader connector.
func SeedSlackCutover(tb testing.TB) *SlackCutoverFixture {
	tb.Helper()
	rig := NewConnectorRig(tb)
	h, ci := rig.Handle, rig.Instance(tb, ConnectorsInstanceWork)
	f := &SlackCutoverFixture{
		StateDir: h.StateDir, Clock: rig.Clock, Handle: h,
		Retained: []string{fakeslack.CutoverSteadyChannel, fakeslack.CutoverWalkChannel, fakeslack.DMBotPublic},
		Purged:   []string{fakeslack.CutoverDroppedChannel, fakeslack.ChannelOffAllowlist, fakeslack.DMBotOffAllowlist},
		New:      []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate, fakeslack.DMBotPrivate, fakeslack.DMNonBot, fakeslack.DMBotToBot, fakeslack.GroupDMBots},
		Cursors:  map[string]string{}, Chunks: map[string]int64{}, Scenario: fakeslack.CutoverScenario(),
		NewItems: map[string]int{fakeslack.ChannelPublic: 33, fakeslack.ChannelPrivate: 4, fakeslack.DMBotPrivate: 1, fakeslack.DMNonBot: 1, fakeslack.DMBotToBot: 1, fakeslack.GroupDMBots: 1},
	}
	f.Legacy = append(slices.Clone(f.Retained), f.Purged...)
	ctx := context.Background()
	var convs []ingest.Conversation
	for _, c := range f.Scenario.Conversations {
		if !slices.Contains(f.Legacy, c.ID) {
			continue
		}
		kind := ingest.ConversationPublicChannel
		if c.Kind == fakeslack.KindPrivate {
			kind = ingest.ConversationPrivateChannel
		}
		if c.Kind == fakeslack.KindIM {
			kind = ingest.ConversationDM
		}
		convs = append(convs, ingest.Conversation{ID: c.ID, Name: c.Name, Kind: kind})
	}
	cutoverMust(tb, ci.SyncConversations(ctx, convs))
	for _, c := range f.Scenario.Conversations {
		if !slices.Contains(f.Legacy, c.ID) {
			continue
		}
		_, err := ci.ApplyMembership(ctx, c.ID, ingest.MembershipReport{Members: c.Members, Complete: true})
		cutoverMust(tb, err)
	}
	for _, u := range f.Scenario.Users {
		cutoverMust(tb, ci.ApplyPosterReports(ctx, []ingest.PosterReport{{ID: u.ID, Name: u.Username, IsBot: ingest.FlagOf(u.IsBot), Gone: ingest.FlagOf(u.Deleted)}}))
	}
	byKey := map[fakeslack.MessageKey]fakeslack.Message{}
	for _, m := range f.Scenario.Messages {
		byKey[m.Key] = m
	}
	for _, m := range f.Scenario.Messages {
		if !slices.Contains(f.Legacy, m.Channel) || m.Phase != 0 || m.Key == fakeslack.MsgCutoverWalkOld || m.Key == fakeslack.MsgCutoverWalkMiddle {
			continue
		}
		at := ContractEpoch.Add(m.Offset)
		id := cutoverTS(at)
		msg := ingest.Message{Kind: ingest.MessageNew, ConversationID: m.Channel, ID: id, AuthorID: m.User, Timestamp: at, Text: m.Text}
		if m.Parent != "" {
			msg.ThreadRootID = cutoverTS(ContractEpoch.Add(byKey[m.Parent].Offset))
		}
		if m.Key == fakeslack.CutoverRoot(m.Channel) {
			msg.ThreadRootID = id
		}
		_, err := ci.ApplyMessage(ctx, m.Channel+":"+id, msg)
		cutoverMust(tb, err)
	}
	// Finish ordinary queued work before installing the explicit inspection
	// chunks. Nothing can later rewrite them merely because setup was unfinished.
	table, err := NewFakeConceptTable()
	cutoverMust(tb, err)
	b := buildLoadBackends(tb, ctx, h.Store, Options{Embedder: &EmbedderOptions{ConceptTable: table}})
	h.Embedder = b.embedder
	drainConnectorQueues(tb, h)
	for _, id := range f.Legacy {
		items, err := h.Store.ListItems(ctx, store.ListFilter{Source: ci.Name(), Scope: id, Limit: 100})
		cutoverMust(tb, err)
		if len(items) < 2 {
			tb.Fatalf("cutover seed %s has fewer than two items", id)
		}
		// Keep the same-thread pair in timestamp order for the explicit chunk.
		var pair []coretype.Item
		for _, it := range items {
			SeedItemEmbedding(tb, h.Store, it)
			_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{Ref: core.ItemRefByID(it.ID), Tags: []string{fakeslack.CutoverAnnotation}}, OpenVisibility)
			cutoverMust(tb, err)
			if it.ExternalID == id+":"+SlackCutoverHWM || it.ExternalID == id+":"+cutoverTS(ContractEpoch.Add(-9*time.Minute)) {
				pair = append(pair, it)
			}
		}
		slices.SortFunc(pair, func(a, b coretype.Item) int { return a.Timestamp.Compare(b.Timestamp) })
		f.Chunks[id] = SeedChunk(tb, h.Store, pair...).ID
		cursor, done := SlackCutoverSteadyCursor, true
		if id == fakeslack.CutoverWalkChannel {
			cursor, done = SlackCutoverWalkCursor, false
		}
		f.Cursors[id] = cursor
		cutoverMust(tb, ci.RecordPageProgress(ctx, id, ingest.FetchResult{Cursor: cursor, CaughtUp: done,
			ThreadMarks: []ingest.ThreadMark{{RootID: SlackCutoverHWM, RootTime: ContractEpoch.Add(-10 * time.Minute), LatestReplyID: cutoverTS(ContractEpoch.Add(-9 * time.Minute)), LatestReplyTime: ContractEpoch.Add(-9 * time.Minute)}}}))
	}
	// Model a channel deselected by the former allowlist without deleting its data.
	convs = slices.DeleteFunc(convs, func(c ingest.Conversation) bool { return c.ID == fakeslack.ChannelOffAllowlist })
	cutoverMust(tb, ci.SyncConversations(ctx, convs))
	f.Baseline = f.observe(tb, ci)
	if _, exists, err := ci.Purge(ctx); err != nil || exists {
		tb.Fatal("seed unexpectedly has purge history")
	}
	var tenants int
	cutoverMust(tb, h.Store.DB().QueryRowContext(ctx, `SELECT count(*) FROM connector_tenants`).Scan(&tenants))
	if tenants != 0 {
		tb.Fatal("seed unexpectedly has a Tenant")
	}
	cutoverMust(tb, h.Store.Close())
	return f
}

// Open uses the ordinary Slack loader over the already closed legacy store.
// Empty readers selects the shared DM roster. An optional second instance starts
// empty in the fake's other workspace; its native channel ID overlaps a newly
// visible primary-workspace channel, keeping namespace attribution observable.
func (f *SlackCutoverFixture) Open(tb testing.TB, readers []SlackReaderOptions, emptyInstance bool) *SlackHarness {
	tb.Helper()
	if readers == nil {
		readers = SlackCutoverReaders("")
	}
	instances := []SlackInstanceOptions{{Name: ConnectorsInstanceWork, Readers: readers}}
	if emptyInstance {
		instances = append(instances, SlackInstanceOptions{Name: ConnectorsInstanceHome, Readers: []SlackReaderOptions{{Key: SlackCutoverEmptyReader, UserID: fakeslack.BotWorkspaceUser, TeamID: fakeslack.BotTeamID}}})
	}
	settings := SlackDefaultSettings
	settings.BackfillBudget = time.Hour
	f.Handle = Load(tb, Options{StateDir: f.StateDir, Slack: &SlackOptions{Clock: f.Clock, Instances: instances, Settings: &settings, Fake: fakeslack.Options{Scenario: &f.Scenario, PageSize: 1}}})
	f.ObserveTransactions(tb)
	return f.Handle.Slack
}

// ObserveTransactions reinstalls the existing store clock/spacing and transaction
// checks after a restart. The recorder also proves that real purge batches ran.
func (f *SlackCutoverFixture) ObserveTransactions(tb testing.TB) *TopicTxRecorder {
	tb.Helper()
	s := f.Handle.Store
	s.SetClock(f.Clock.Now)
	s.SetTopicSleep(func(ctx context.Context, d time.Duration) error { f.Clock.Sleep(ctx, d); return ctx.Err() })
	r := RecordTopicTx(tb, s)
	tb.Cleanup(func() { CheckTopicTxUntagged(tb, r.Records()) })
	return r
}

// Observe reads all populations without changing their stored state.
func (f *SlackCutoverFixture) Observe(tb testing.TB) SlackCutoverSnapshot {
	tb.Helper()
	return f.observe(tb, f.Handle.Slack.Instance())
}

func (f *SlackCutoverFixture) observe(tb testing.TB, ci *core.ConnectorInstance) SlackCutoverSnapshot {
	tb.Helper()
	ctx, s := context.Background(), f.Handle.Store
	out := SlackCutoverSnapshot{Conversations: map[string]core.ConnectorConversation{}, Progress: map[string]core.ConnectorIngestState{}, Marks: map[string][]ingest.ThreadMark{}, Items: map[string][]coretype.Item{}, Chunks: map[string]*coretype.Chunk{}, Vectors: map[int64]bool{}, ChunkVectors: map[string]bool{}, Annotations: map[int64]int{}}
	convs, err := ci.Conversations(ctx)
	cutoverMust(tb, err)
	for _, c := range convs {
		out.Conversations[c.NativeID] = c
		st, err := ci.IngestState(ctx, c.NativeID)
		cutoverMust(tb, err)
		out.Progress[c.NativeID] = st
		out.Marks[c.NativeID], err = ci.ThreadMarks(ctx, c.NativeID, time.Unix(0, 0), f.Clock.Now().Add(time.Hour))
		cutoverMust(tb, err)
		out.Items[c.NativeID], err = s.ListItems(ctx, store.ListFilter{Source: ci.Name(), Scope: c.NativeID, WithAnnotations: true, Limit: 1000})
		cutoverMust(tb, err)
	}
	for id, chunk := range f.Chunks {
		chs, err := s.ChunksByIDs(ctx, []int64{chunk})
		cutoverMust(tb, err)
		out.Chunks[id] = chs[chunk]
		out.ChunkVectors[id] = cutoverHasActiveVector(tb, s, store.EmbeddingKindChunk, chunk)
	}
	// Check seeded IDs directly: joining to surviving items would conceal an
	// orphan annotation or vector after deletion.
	items := f.Baseline.Items
	if items == nil {
		items = out.Items
	}
	for _, population := range items {
		for _, it := range population {
			out.Vectors[it.ID] = cutoverHasActiveVector(tb, s, store.EmbeddingKindItem, it.ID)
			var n int
			cutoverMust(tb, s.DB().QueryRowContext(ctx, `SELECT count(*) FROM annotations WHERE item_id = ?`, it.ID).Scan(&n))
			out.Annotations[it.ID] = n
		}
	}
	out.Posters, err = ci.KnownPosters(ctx)
	cutoverMust(tb, err)
	return out
}

func cutoverHasActiveVector(tb testing.TB, s *store.Store, kind store.EmbeddingKind, id int64) bool {
	tb.Helper()
	model, ok, err := s.GetActiveModelID(context.Background())
	cutoverMust(tb, err)
	if !ok {
		tb.Fatal("cutover observation requires an active model")
	}
	var n int
	cutoverMust(tb, s.DB().QueryRowContext(context.Background(), `SELECT count(*) FROM embeddings WHERE row_key = ?`, fmt.Sprintf("%s:%d:%s", kind, id, model)).Scan(&n))
	return n == 1
}

// PostCarryOn adds a new owner-to-Reader DM post and a reply beyond a retained
// thread's mark. All payloads remain in the fixture, and the fake owns their IDs.
func (f *SlackCutoverFixture) PostCarryOn(tb testing.TB) {
	tb.Helper()
	f.Clock.Advance(time.Minute)
	fake := f.Handle.Slack.Fake
	fake.Post(tb, fakeslack.Message{Key: fakeslack.MsgCutoverNext, Channel: fakeslack.DMBotPublic, User: fakeslack.UserDMBotPublic, Text: fakeslack.MessageToken(fakeslack.MsgCutoverNext)})
	fake.Post(tb, fakeslack.Message{Key: fakeslack.MsgCutoverNextReply, Channel: fakeslack.CutoverSteadyChannel, User: fakeslack.UserOwner, Parent: fakeslack.CutoverRoot(fakeslack.CutoverSteadyChannel), Text: fakeslack.MessageToken(fakeslack.MsgCutoverNextReply)})
}

// SlackCutoverRequests selects one conversation and safe Reader label from the
// fake log; no other conversation's backfill can conceal a replay in this count.
func SlackCutoverRequests(fake *fakeslack.Server, from int, reader, conversation, method string) []fakeslack.Request {
	var out []fakeslack.Request
	for _, r := range fake.Requests()[from:] {
		if (reader == "" || r.TokenName == reader) && r.Channel == conversation && r.Method == method {
			out = append(out, r)
		}
	}
	return out
}

// CheckSlackCutoverCaps applies the shared method tiers independently to each
// Reader's safe counters and timestamped requests, including discovery/backfill.
func CheckSlackCutoverCaps(tb testing.TB, fake *fakeslack.Server, readers ...string) {
	tb.Helper()
	for _, reader := range readers {
		for method, tier := range slackconn.Tiers() {
			var times []time.Time
			for _, r := range fake.Requests() {
				if r.TokenName == reader && r.Method == method {
					times = append(times, r.At)
				}
			}
			if fake.TokenCount(reader, method) != len(times) {
				tb.Fatalf("%s %s: safe count disagrees with requests", reader, method)
			}
			if n := MaxInRollingWindow(times, slackconn.RateWindow); n > tier.Cap() {
				tb.Fatalf("%s %s: rolling count %d exceeds cap %d", reader, method, n, tier.Cap())
			}
		}
	}
}

// Cycle runs a bounded normal runner cycle without hiding source failures.
func SlackCutoverCycle(tb testing.TB, s *SlackHarness) connector.CycleReport {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), SurfaceCallTimeout)
	defer cancel()
	r := s.Runner.Cycle(ctx)
	if ctx.Err() != nil {
		tb.Fatal("cutover cycle exceeded its backstop")
	}
	return r
}

func cutoverTS(t time.Time) string { return fmt.Sprintf("%d.%06d", t.Unix(), t.Nanosecond()/1000) }
func cutoverMust(tb testing.TB, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatal(err)
	}
}

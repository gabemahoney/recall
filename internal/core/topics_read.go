package core

// The Topic get, list and owners operations (SR-1.2, SR-1.4, SR-1.5,
// SR-2.3, SR-5.1, SR-5.9, SR-7.1 to SR-7.3, SR-9.1 to SR-9.5, SR-14.1,
// SR-14.3). Design: docs/architecture/topics.md.
//
// # What they do
//
// get reads one of the acting owner's Topics: its display key, aliases and
// every value, byte for byte, in position order, a page at a time. list
// reads the acting owner's Topics by folded display key, each with its
// value count, with the owner's usage on every page. owners (admin only)
// lists the owners that have at least one live Topic. Every page is read in
// one store snapshot (store.ReadTopicGet, ReadTopicList, ReadTopicOwners),
// which decides liveness once, so staged, removed and collapsed rows never
// appear.
//
// # Two forms
//
// Each operation has the two forms usage has (topics_usage.go): over an
// open store (TopicGet, TopicList, TopicOwners; serve's closures) and over
// a state directory (TopicGetStateDir, TopicListStateDir,
// TopicOwnersStateDir; the one-shot CLI). The state-directory form
// classifies and reads through read-only opens, never sets the enforcement
// latch, never creates or migrates a database, and reads a missing database
// as empty.
//
// # Order
//
// After tier 2 (the probe) and tier 3 (classification), each runs:
//
//	tier 4: a non-admin gets `admin caller required` when it supplies
//	  `owner`, calls owners, or presents a well-formed admin-marked Topic
//	  cursor of any Topic tag (TopicCursorCarriesAdminMarker), even with
//	  fresh parameters beside it; admin on get or list with neither a cursor
//	  nor `owner` gets the missing-owner refusal (never on owners, and never
//	  with a cursor, an empty one included: the cursor names the target).
//	tier 5, with a cursor present: cursor exclusivity first, naming every
//	  fresh parameter given, in documented order, without validating them;
//	  then cursor validity: every unusable cursor gets the one invalid-cursor
//	  text.
//	tier 5, without a cursor, in documented order: get's `key` (required,
//	  then internal/topickey's checks); `k`; `max_total`; `owner` (admin's
//	  well-formedness check on get and list, PendingTopicTarget.CheckOwner;
//	  `owner: not accepted by this operation` on owners); `intent`, which
//	  has no rule.
//	the read, in one snapshot. A failure is tier 2.
//
// # Cursor binding
//
// A cursor is bound to the caller the call was answered for (see
// cursor.go's header): an owner's cursor carries its identity, admin's the
// marker and, on get and list, the target. A presented cursor is usable
// only when its binding fits the presenter: an owner's cursor must carry
// the presenting owner's identity (compared bytewise), an admin's must carry
// the marker. Anything else is the invalid-cursor text, whatever the cause
// (so it says nothing about another owner), and admin presenting a bot's
// cursor never gets the missing-owner refusal. The acting owner of a
// cursor call is the one the binding names, so a chain reveals nothing
// about, and reads nothing of, another owner. Owner scoping is applied again
// on every page, from the classified caller or the admin's target.
//
// # Paging
//
// k defaults to DefaultK (at most MaxK); max_total defaults, for all three
// operations, to the largest signed 64-bit integer. A page holds at most the
// lesser of k and the remaining budget (max_total less the delivered count),
// and arithmetic never overflows (delivered never passes max_total). has_more
// is true when items remain and the budget allows another page, and carries
// the cursor; more_beyond_budget is true when items remain and the budget is
// spent. A Topic cursor whose delivered count equals its max_total is
// consistent: it reads with a zero limit and answers an empty final page,
// more_beyond_budget true exactly when items remain after its position.
//
// # Chains
//
// A get chain follows its Topic by owner-local number, keyed on position; a
// number the owner does not hold, or a Topic no longer live, reads as not
// found, and the display key and aliases are re-read on every page. A list
// chain is keyed on the last folded display key, so a Topic deleted and
// re-created with the same folded display key keeps its place. An owners
// chain is keyed on owner identity. No merge handling is here (Epic 11).
//
// # Availability
//
// Like usage, these never consult the message availability gate, the ingest
// gate or the embedder, and write no query-log row (Epic 20).

import (
	"context"
	"errors"
	"math"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// TopicPageParams are the paging parameters get, list and owners share,
// each presence-tracked: supplied means present, an empty string (for
// cursor) included.
type TopicPageParams struct {
	// K is the `k` parameter; KSupplied says it was supplied.
	K         int64
	KSupplied bool

	// MaxTotal is the `max_total` parameter.
	MaxTotal         int64
	MaxTotalSupplied bool

	// Cursor is the `cursor` parameter, as given; CursorSupplied says it
	// was supplied (an empty cursor is a presented, unusable cursor).
	Cursor         string
	CursorSupplied bool
}

// TopicGetRequest is the get operation's request (SR-5.1): the common
// parameters (`owner`, `intent`), the paging parameters, and `key`.
type TopicGetRequest struct {
	TopicRequest
	TopicPageParams

	// Key is the `key` parameter as given; KeySupplied says it was supplied.
	Key         string
	KeySupplied bool
}

// TopicListRequest is the list operation's request.
type TopicListRequest struct {
	TopicRequest
	TopicPageParams
}

// TopicOwnersRequest is the owners operation's request. It carries the
// common `owner` so that an admin's supplying one is refused as the
// catalogue says (`owner: not accepted by this operation`).
type TopicOwnersRequest struct {
	TopicRequest
	TopicPageParams
}

// TopicGetValue is one value of a get page: its exact text. No result
// field carries a value's position (SR-5.9).
type TopicGetValue struct {
	Value string `json:"value"`
}

// TopicGetResult is the get page (SR-5.9), its field order the JSON order.
// Not found: Found false, DisplayKey and Aliases absent, Results empty,
// both flags false, no cursor. Results is never nil; Cursor is absent on a
// final page.
type TopicGetResult struct {
	Found            bool            `json:"found"`
	DisplayKey       string          `json:"display_key,omitempty"`
	Aliases          []string        `json:"aliases,omitzero"`
	Results          []TopicGetValue `json:"results"`
	HasMore          bool            `json:"has_more"`
	MoreBeyondBudget bool            `json:"more_beyond_budget"`
	Cursor           string          `json:"cursor,omitempty"`
}

func (TopicGetResult) isTopicResult() {}

// TopicListRow is one Topic of a list page.
type TopicListRow struct {
	DisplayKey string   `json:"display_key"`
	Aliases    []string `json:"aliases"`
	// Values is the Topic's live value count.
	Values int64 `json:"values"`
}

// TopicListResult is the list page (SR-5.9). Usage is the usage result's
// own object, with the limits of the loaded Topics config.
type TopicListResult struct {
	Results          []TopicListRow   `json:"results"`
	Usage            TopicUsageResult `json:"usage"`
	HasMore          bool             `json:"has_more"`
	MoreBeyondBudget bool             `json:"more_beyond_budget"`
	Cursor           string           `json:"cursor,omitempty"`
}

func (TopicListResult) isTopicResult() {}

// TopicOwnerRow is one owner of an owners page.
type TopicOwnerRow struct {
	Owner      string `json:"owner"`
	Topics     int64  `json:"topics"`
	ValuesUsed int64  `json:"values_used"`
	BytesUsed  int64  `json:"bytes_used"`
}

// TopicOwnersResult is the owners page (SR-5.9).
type TopicOwnersResult struct {
	Results          []TopicOwnerRow `json:"results"`
	HasMore          bool            `json:"has_more"`
	MoreBeyondBudget bool            `json:"more_beyond_budget"`
	Cursor           string          `json:"cursor,omitempty"`
}

func (TopicOwnersResult) isTopicResult() {}

// --- shared steps ---------------------------------------------------------

// topicPaging is a page's resolved k and budget: fresh from the request, or
// frozen in the cursor.
type topicPaging struct {
	k         int
	maxTotal  int64
	delivered int64
}

// limit is the most results this page may hold: the lesser of k and the
// remaining budget. delivered never exceeds maxTotal, so it cannot go negative.
func (p topicPaging) limit() int64 {
	return min(int64(p.k), p.maxTotal-p.delivered)
}

// finish classifies a page of n results of which `more` were followed by
// further items: the new delivered count, has_more (items remain and the
// budget allows another page) and more_beyond_budget (items remain, budget
// spent).
func (p topicPaging) finish(n int, more bool) (delivered int64, hasMore, beyond bool) {
	delivered = p.delivered + int64(n)
	return delivered, more && delivered < p.maxTotal, more && delivered >= p.maxTotal
}

// freshTopicPaging validates `k` then `max_total` of a fresh call (tier 5,
// documented order) and resolves their defaults.
func freshTopicPaging(pg TopicPageParams) (topicPaging, error) {
	p := topicPaging{k: DefaultK, maxTotal: math.MaxInt64}
	if pg.KSupplied {
		switch {
		case pg.K < 1:
			return topicPaging{}, TopicKTooSmallError(pg.K)
		case pg.K > MaxK:
			return topicPaging{}, TopicKTooLargeError(pg.K)
		}
		p.k = int(pg.K)
	}
	return p, nil
}

// freshTopicBudget is the max_total half of freshTopicPaging, split out
// because get checks `key` between nothing and `k` but the two stay adjacent.
func freshTopicBudget(p topicPaging, pg TopicPageParams) (topicPaging, error) {
	if pg.MaxTotalSupplied {
		if pg.MaxTotal < 1 {
			return topicPaging{}, TopicMaxTotalTooSmallError(pg.MaxTotal)
		}
		p.maxTotal = pg.MaxTotal
	}
	return p, nil
}

// topicReadTier4 is the tier-4 step of the three reads (see the file
// comment). It returns nil when the call may go on.
func topicReadTier4(caller TopicCaller, req TopicRequest, pg TopicPageParams, adminOnly bool) error {
	if caller.IsAdmin() {
		if !pg.CursorSupplied && !req.OwnerSupplied && !adminOnly {
			return ErrTopicOwnerRequired
		}
		return nil
	}
	if !caller.IsOwner() {
		return ErrTopicCallerIdentityRequired
	}
	if adminOnly || req.OwnerSupplied || (pg.CursorSupplied && TopicCursorCarriesAdminMarker(pg.Cursor)) {
		return ErrTopicAdminCallerRequired
	}
	return nil
}

// topicCursorExclusivity is a cursor call's first tier-5 check: the fresh
// parameters supplied beside it, by MCP name in documented order (offenders
// are not otherwise validated).
func topicCursorExclusivity(req TopicRequest, pg TopicPageParams, key bool) error {
	var names []string
	if key {
		names = append(names, "key")
	}
	if pg.KSupplied {
		names = append(names, "k")
	}
	if pg.MaxTotalSupplied {
		names = append(names, "max_total")
	}
	if req.OwnerSupplied {
		names = append(names, "owner")
	}
	if req.IntentSupplied {
		names = append(names, "intent")
	}
	if len(names) > 0 {
		return TopicCursorExclusiveError(names)
	}
	return nil
}

// topicCursorActingOwner is the cursor-validity step for the presenting
// caller: the owner the chain acts on ("" for an owners cursor), or false
// when the binding does not fit the presenter. An owner may continue only a
// cursor issued to its own identity (bytewise); admin only one carrying the
// marker, which names the target.
func topicCursorActingOwner(caller TopicCaller, b TopicCursorBinding) (string, bool) {
	if caller.IsAdmin() {
		return b.Target, b.Admin
	}
	return b.Owner, !b.Admin && b.Owner != "" && b.Owner == caller.Owner()
}

// topicNextBinding is the binding of the cursors a call issues: bound to the
// caller the call was answered for. singleOwner false (owners) carries no
// target.
func topicNextBinding(admin bool, owner string, singleOwner bool) TopicCursorBinding {
	if !admin {
		return TopicCursorBinding{Owner: owner}
	}
	if !singleOwner {
		return TopicCursorBinding{Admin: true}
	}
	return TopicCursorBinding{Admin: true, Target: owner}
}

// --- get ------------------------------------------------------------------

// topicGetPlan is a get call after tiers 4 and 5.
type topicGetPlan struct {
	owner  string
	admin  bool
	paging topicPaging
	// by key (fresh) or by number (a cursor's chain).
	foldedKey string
	byNumber  bool
	number    int64
	after     int64
}

func planTopicGet(caller TopicCaller, req TopicGetRequest) (topicGetPlan, error) {
	if err := topicReadTier4(caller, req.TopicRequest, req.TopicPageParams, false); err != nil {
		return topicGetPlan{}, err
	}
	if req.CursorSupplied {
		if err := topicCursorExclusivity(req.TopicRequest, req.TopicPageParams, req.KeySupplied); err != nil {
			return topicGetPlan{}, err
		}
		c, err := DecodeTopicGetCursor(req.Cursor)
		if err != nil {
			return topicGetPlan{}, ErrTopicCursorInvalid
		}
		owner, ok := topicCursorActingOwner(caller, c.TopicCursorBinding)
		if !ok {
			return topicGetPlan{}, ErrTopicCursorInvalid
		}
		return topicGetPlan{
			owner: owner, admin: caller.IsAdmin(),
			paging:   topicPaging{k: c.K, maxTotal: c.MaxTotal, delivered: c.Delivered},
			byNumber: true, number: c.TopicNumber, after: c.AfterPosition,
		}, nil
	}

	pending, err := caller.Target(req.targeting())
	if err != nil {
		return topicGetPlan{}, err
	}
	// Tier 5, in documented order: key, k, max_total, owner, intent.
	if !req.KeySupplied {
		return topicGetPlan{}, ErrTopicKeyRequired
	}
	key, err := topickey.Parse(topickey.ParamKey, req.Key)
	if err != nil {
		var ke *topickey.Error
		if errors.As(err, &ke) {
			if te := TopicKeyError(ke.Rule); te != nil {
				return topicGetPlan{}, te
			}
		}
		return topicGetPlan{}, ErrTopicDatabaseUnavailable // unreachable: Parse refuses only with a rule
	}
	paging, err := freshTopicPaging(req.TopicPageParams)
	if err != nil {
		return topicGetPlan{}, err
	}
	if paging, err = freshTopicBudget(paging, req.TopicPageParams); err != nil {
		return topicGetPlan{}, err
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return topicGetPlan{}, err
	}
	return topicGetPlan{owner: target.Owner(), admin: target.ByAdmin(), paging: paging, foldedKey: key.Folded, after: -1}, nil
}

// topicGet runs a planned get through read, which answers one store query.
func topicGet(plan topicGetPlan, read func(store.TopicGetQuery) (store.TopicGetPage, error)) (TopicGetResult, error) {
	page, err := read(store.TopicGetQuery{
		Owner: plan.owner, FoldedKey: plan.foldedKey, ByNumber: plan.byNumber, TopicNumber: plan.number,
		AfterPosition: plan.after, Limit: plan.paging.limit(),
	})
	if err != nil {
		return TopicGetResult{}, ErrTopicDatabaseUnavailable
	}
	res := TopicGetResult{Results: []TopicGetValue{}}
	if !page.Found {
		return res, nil
	}
	aliases := page.Aliases
	if aliases == nil {
		aliases = []string{}
	}
	res.Found, res.DisplayKey, res.Aliases = true, page.DisplayKey, aliases
	for _, v := range page.Values {
		res.Results = append(res.Results, TopicGetValue{Value: string(v.Bytes)})
	}
	delivered, hasMore, beyond := plan.paging.finish(len(page.Values), page.More)
	res.HasMore, res.MoreBeyondBudget = hasMore, beyond
	if hasMore {
		tok, err := EncodeTopicGetCursor(&TopicGetCursor{
			TopicCursorBinding: topicNextBinding(plan.admin, plan.owner, true),
			TopicNumber:        page.TopicNumber, K: plan.paging.k, MaxTotal: plan.paging.maxTotal,
			Delivered: delivered, AfterPosition: page.Values[len(page.Values)-1].Position,
		})
		if err != nil {
			return TopicGetResult{}, ErrTopicDatabaseUnavailable
		}
		res.Cursor = tok
	}
	return res, nil
}

// TopicGet is the get operation over the open store s, the form serve's
// closure calls (see the file comment for the order).
func TopicGet(ctx context.Context, s *store.Store, req TopicGetRequest, opts ...TopicOption) (TopicGetResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicGetResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicGetResult{}, err
	}
	plan, err := planTopicGet(caller, req)
	if err != nil {
		return TopicGetResult{}, err
	}
	return topicGet(plan, func(q store.TopicGetQuery) (store.TopicGetPage, error) { return s.ReadTopicGet(ctx, q) })
}

// TopicGetStateDir is the get operation over the database of stateDir, the
// form the one-shot CLI calls. It reads only; a missing database reads as
// no Topic.
func TopicGetStateDir(ctx context.Context, stateDir string, req TopicGetRequest, opts ...TopicOption) (TopicGetResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicGetResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicGetResult{}, err
	}
	plan, err := planTopicGet(caller, req)
	if err != nil {
		return TopicGetResult{}, err
	}
	return topicGet(plan, func(q store.TopicGetQuery) (store.TopicGetPage, error) {
		return store.ReadTopicGetStateDir(ctx, stateDir, q)
	})
}

// --- list -----------------------------------------------------------------

// topicListPlan is a list call after tiers 4 and 5.
type topicListPlan struct {
	owner    string
	admin    bool
	paging   topicPaging
	afterKey string
}

func planTopicList(caller TopicCaller, req TopicListRequest) (topicListPlan, error) {
	if err := topicReadTier4(caller, req.TopicRequest, req.TopicPageParams, false); err != nil {
		return topicListPlan{}, err
	}
	if req.CursorSupplied {
		if err := topicCursorExclusivity(req.TopicRequest, req.TopicPageParams, false); err != nil {
			return topicListPlan{}, err
		}
		c, err := DecodeTopicListCursor(req.Cursor)
		if err != nil {
			return topicListPlan{}, ErrTopicCursorInvalid
		}
		owner, ok := topicCursorActingOwner(caller, c.TopicCursorBinding)
		if !ok {
			return topicListPlan{}, ErrTopicCursorInvalid
		}
		return topicListPlan{
			owner: owner, admin: caller.IsAdmin(),
			paging:   topicPaging{k: c.K, maxTotal: c.MaxTotal, delivered: c.Delivered},
			afterKey: c.AfterKey,
		}, nil
	}

	pending, err := caller.Target(req.targeting())
	if err != nil {
		return topicListPlan{}, err
	}
	// Tier 5, in documented order: k, max_total, owner, intent.
	paging, err := freshTopicPaging(req.TopicPageParams)
	if err != nil {
		return topicListPlan{}, err
	}
	if paging, err = freshTopicBudget(paging, req.TopicPageParams); err != nil {
		return topicListPlan{}, err
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return topicListPlan{}, err
	}
	return topicListPlan{owner: target.Owner(), admin: target.ByAdmin(), paging: paging}, nil
}

func topicList(plan topicListPlan, cfg topicConfig, read func(store.TopicListQuery) (store.TopicListPage, error)) (TopicListResult, error) {
	page, err := read(store.TopicListQuery{Owner: plan.owner, AfterKey: plan.afterKey, Limit: plan.paging.limit()})
	if err != nil {
		return TopicListResult{}, ErrTopicDatabaseUnavailable
	}
	res := TopicListResult{Results: make([]TopicListRow, 0, len(page.Topics)), Usage: newTopicUsageResult(page.Usage, cfg.limits)}
	for _, t := range page.Topics {
		aliases := t.Aliases
		if aliases == nil {
			aliases = []string{}
		}
		res.Results = append(res.Results, TopicListRow{DisplayKey: t.DisplayKey, Aliases: aliases, Values: t.Values})
	}
	delivered, hasMore, beyond := plan.paging.finish(len(page.Topics), page.More)
	res.HasMore, res.MoreBeyondBudget = hasMore, beyond
	if hasMore {
		tok, err := EncodeTopicListCursor(&TopicListCursor{
			TopicCursorBinding: topicNextBinding(plan.admin, plan.owner, true),
			K:                  plan.paging.k, MaxTotal: plan.paging.maxTotal, Delivered: delivered,
			AfterKey: page.Topics[len(page.Topics)-1].FoldedKey,
		})
		if err != nil {
			return TopicListResult{}, ErrTopicDatabaseUnavailable
		}
		res.Cursor = tok
	}
	return res, nil
}

// TopicList is the list operation over the open store s.
func TopicList(ctx context.Context, s *store.Store, req TopicListRequest, opts ...TopicOption) (TopicListResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicListResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicListResult{}, err
	}
	plan, err := planTopicList(caller, req)
	if err != nil {
		return TopicListResult{}, err
	}
	return topicList(plan, cfg, func(q store.TopicListQuery) (store.TopicListPage, error) { return s.ReadTopicList(ctx, q) })
}

// TopicListStateDir is the list operation over the database of stateDir.
func TopicListStateDir(ctx context.Context, stateDir string, req TopicListRequest, opts ...TopicOption) (TopicListResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicListResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicListResult{}, err
	}
	plan, err := planTopicList(caller, req)
	if err != nil {
		return TopicListResult{}, err
	}
	return topicList(plan, cfg, func(q store.TopicListQuery) (store.TopicListPage, error) {
		return store.ReadTopicListStateDir(ctx, stateDir, q)
	})
}

// --- owners ---------------------------------------------------------------

// topicOwnersPlan is an owners call after tiers 4 and 5.
type topicOwnersPlan struct {
	paging     topicPaging
	afterOwner string
}

func planTopicOwners(caller TopicCaller, req TopicOwnersRequest) (topicOwnersPlan, error) {
	if err := topicReadTier4(caller, req.TopicRequest, req.TopicPageParams, true); err != nil {
		return topicOwnersPlan{}, err
	}
	if req.CursorSupplied {
		if err := topicCursorExclusivity(req.TopicRequest, req.TopicPageParams, false); err != nil {
			return topicOwnersPlan{}, err
		}
		c, err := DecodeTopicOwnersCursor(req.Cursor)
		if err != nil {
			return topicOwnersPlan{}, ErrTopicCursorInvalid
		}
		if _, ok := topicCursorActingOwner(caller, c.TopicCursorBinding); !ok {
			return topicOwnersPlan{}, ErrTopicCursorInvalid
		}
		return topicOwnersPlan{
			paging:     topicPaging{k: c.K, maxTotal: c.MaxTotal, delivered: c.Delivered},
			afterOwner: c.AfterOwner,
		}, nil
	}
	// Tier 5, in documented order: k, max_total, owner, intent.
	paging, err := freshTopicPaging(req.TopicPageParams)
	if err != nil {
		return topicOwnersPlan{}, err
	}
	if paging, err = freshTopicBudget(paging, req.TopicPageParams); err != nil {
		return topicOwnersPlan{}, err
	}
	if req.OwnerSupplied {
		return topicOwnersPlan{}, ErrTopicOwnerNotAccepted
	}
	return topicOwnersPlan{paging: paging}, nil
}

func topicOwners(plan topicOwnersPlan, read func(store.TopicOwnersQuery) (store.TopicOwnersPage, error)) (TopicOwnersResult, error) {
	page, err := read(store.TopicOwnersQuery{AfterOwner: plan.afterOwner, Limit: plan.paging.limit()})
	if err != nil {
		return TopicOwnersResult{}, ErrTopicDatabaseUnavailable
	}
	res := TopicOwnersResult{Results: make([]TopicOwnerRow, 0, len(page.Owners))}
	for _, o := range page.Owners {
		res.Results = append(res.Results, TopicOwnerRow{
			Owner: o.Owner, Topics: o.Usage.TopicsUsed, ValuesUsed: o.Usage.ValuesUsed, BytesUsed: o.Usage.BytesUsed,
		})
	}
	delivered, hasMore, beyond := plan.paging.finish(len(page.Owners), page.More)
	res.HasMore, res.MoreBeyondBudget = hasMore, beyond
	if hasMore {
		tok, err := EncodeTopicOwnersCursor(&TopicOwnersCursor{
			TopicCursorBinding: topicNextBinding(true, "", false),
			K:                  plan.paging.k, MaxTotal: plan.paging.maxTotal, Delivered: delivered,
			AfterOwner: page.Owners[len(page.Owners)-1].Owner,
		})
		if err != nil {
			return TopicOwnersResult{}, ErrTopicDatabaseUnavailable
		}
		res.Cursor = tok
	}
	return res, nil
}

// TopicOwners is the owners operation (admin only) over the open store s.
func TopicOwners(ctx context.Context, s *store.Store, req TopicOwnersRequest, opts ...TopicOption) (TopicOwnersResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicOwnersResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicOwnersResult{}, err
	}
	plan, err := planTopicOwners(caller, req)
	if err != nil {
		return TopicOwnersResult{}, err
	}
	return topicOwners(plan, func(q store.TopicOwnersQuery) (store.TopicOwnersPage, error) { return s.ReadTopicOwners(ctx, q) })
}

// TopicOwnersStateDir is the owners operation over the database of stateDir.
func TopicOwnersStateDir(ctx context.Context, stateDir string, req TopicOwnersRequest, opts ...TopicOption) (TopicOwnersResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicOwnersResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicOwnersResult{}, err
	}
	plan, err := planTopicOwners(caller, req)
	if err != nil {
		return TopicOwnersResult{}, err
	}
	return topicOwners(plan, func(q store.TopicOwnersQuery) (store.TopicOwnersPage, error) {
		return store.ReadTopicOwnersStateDir(ctx, stateDir, q)
	})
}

package core

// The Topic search operation (SR-1.2, SR-1.4, SR-4.4, SR-5.1, SR-5.9, SR-6.1,
// SR-6.5, SR-7.1 to SR-7.3, SR-9.1 to SR-9.5, SR-11.1, SR-14.1). Design:
// docs/architecture/topics.md.
//
// # What it does today
//
// Lexical search over the acting owner's Topic values, within one Topic
// (`key`) or across all of the owner's live Topics, in SR-6.5's order: score
// descending, then the folded display key, then the position. Every word of
// `text` must match the value or its Topic's keys (store.ReadTopicLexical,
// the all-words form), so a Topic's keys act as part of each of its values.
// Semantic and hybrid use topics_semantic.go when embedding inputs are
// supplied; otherwise they are refused at tier 6. Search never touches the
// message availability gate or the ingest gate. Shared query logging runs
// after the final outcome, without changing Topic data.
//
// # Two forms
//
// Like get (topics_read.go), search runs over an open store (TopicSearch,
// serve's closure) and over a state directory (TopicSearchStateDir, the
// one-shot CLI, which reads through read-only opens and reads a missing
// database as an empty page).
//
// # Order
//
// After tier 2 (the probe) and tier 3 (classification), the same tier-4
// step as get and list (topicReadTier4), then:
//
//	tier 5, with a cursor: exclusivity first, naming every supplied fresh
//	  parameter in documented order; then cursor validity (one text).
//	tier 5, without a cursor, in documented order:
//	  1. `text`: required (missing, empty or whitespace-only), then not
//	     valid UTF-8, then over TopicEmbeddingBound bytes. The bound is
//	     checked only when the effective mode is semantic or hybrid: the
//	     supplied mode, or the default (semantic) when none is supplied. A
//	     supplied mode that is no Topic search mode, the empty one included,
//	     never triggers it. So an over-bound text with an invalid mode
//	     reports the mode error; with an invalid key and an invalid mode, the
//	     key error (the key is checked before the mode); and with the
//	     default, semantic or hybrid mode, the bound error before any key,
//	     mode, k or max_total error.
//	  2. `key`, through internal/topickey (a supplied empty key is refused).
//	  3. `mode`.
//	  4. `k`, then 5. `max_total`; then `owner` (admin's well-formedness
//	     check) and `intent`, which has no rule.
//	tier 6: semantic and hybrid require usable embedding inputs and a
//	  recorded current model. Query embedding then precedes the snapshot.
//	  The backend's whole-query refusal follows every other check.
//	the read, in one snapshot. A failure is tier 2.
//
// # Paging and chains
//
// k defaults to DefaultK; max_total defaults to DefaultMaxTotal (100), unlike
// get and list: a default chain stops there and says so with
// more_beyond_budget. Every page re-runs the search with its frozen
// parameters, ranks the top max_total+1 candidates (saturating; one more than
// the budget, so the last page can tell results remain beyond it) and resumes
// strictly after the cursor's last (score, folded display key, position);
// the score travels bit-exact in the cursor. A page holds at most the lesser
// of k and the remaining budget; has_more, more_beyond_budget and the cursor
// follow topicPaging.finish. A within-Topic chain follows its Topic by
// owner-local number, so a Topic gone by a later page reads as not found.
// Cursor binding and admin targeting are get's and list's (see
// topics_read.go): the cursor's binding names the acting owner.
// Everything is read in one store snapshot per page, scoped to the owner in
// every statement. Store reads share merge-aware placement and liveness.

import (
	"context"
	"errors"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// The Topic search modes (SR-6.1), exported for the bindings and tests, and
// the mode used when none is supplied.
const (
	TopicSearchModeLexical  = "lexical"
	TopicSearchModeSemantic = "semantic"
	TopicSearchModeHybrid   = "hybrid"

	// TopicSearchDefaultMode is the mode of a call that supplies none.
	TopicSearchDefaultMode = TopicSearchModeSemantic
)

// TopicSearchModeValid reports whether mode is one of the three Topic search
// modes. The comparison is exact: no trimming or case folding.
func TopicSearchModeValid(mode string) bool {
	switch mode {
	case TopicSearchModeLexical, TopicSearchModeSemantic, TopicSearchModeHybrid:
		return true
	}
	return false
}

// topicSearchUsesEmbedding reports whether mode is semantic or hybrid, the
// modes the embedding bound and tier 6 apply to.
func topicSearchUsesEmbedding(mode string) bool {
	return mode == TopicSearchModeSemantic || mode == TopicSearchModeHybrid
}

// topicSearchTextUsable reports whether text is one a fresh search under
// mode accepts: not blank, valid UTF-8, and under embedding modes within
// TopicEmbeddingBound bytes.
func topicSearchTextUsable(mode, text string) bool {
	return strings.TrimSpace(text) != "" && utf8.ValidString(text) &&
		(!topicSearchUsesEmbedding(mode) || len(text) <= TopicEmbeddingBound)
}

// TopicSearchRequest is the search operation's request (SR-5.1): the common
// parameters (`owner`, `intent`), the paging parameters and the search's own,
// each presence-tracked (an empty string counts as supplied).
type TopicSearchRequest struct {
	TopicRequest
	TopicPageParams

	// Text is the `text` parameter.
	Text         string
	TextSupplied bool

	// Key is the `key` parameter: it limits the search to one Topic.
	Key         string
	KeySupplied bool

	// Mode is the `mode` parameter, one of the TopicSearchMode names.
	Mode         string
	ModeSupplied bool
}

// TopicSearchRow is one result of a search page. No row carries a position,
// timestamp or internal ID (SR-5.9).
type TopicSearchRow struct {
	Value string  `json:"value"`
	Score float64 `json:"score"`
	// DisplayKey is the Topic's display key (never an alias), on the results
	// of a search across Topics only.
	DisplayKey string `json:"display_key,omitempty"`
}

// TopicSearchResult is the search page (SR-5.9), its field order the JSON
// order. Found is present only within one Topic (a key, or a cursor that
// follows one); a Topic that does not exist gives Found false, no results,
// both flags false and no cursor. Results is never nil; Cursor is absent on
// a final page. NotYetSearchable is present only for semantic and hybrid.
type TopicSearchResult struct {
	Found            *bool            `json:"found,omitempty"`
	Results          []TopicSearchRow `json:"results"`
	HasMore          bool             `json:"has_more"`
	MoreBeyondBudget bool             `json:"more_beyond_budget"`
	Cursor           string           `json:"cursor,omitempty"`
	NotYetSearchable *int64           `json:"not_yet_searchable,omitempty"`
}

func (TopicSearchResult) isTopicResult() {}

// topicSearchPlan is a search call after tiers 4 and 5.
type topicSearchPlan struct {
	owner  string
	admin  bool
	paging topicPaging
	mode   string
	text   string

	allTopics bool
	byNumber  bool
	number    int64
	foldedKey string

	resume bool
	after  store.TopicLexicalPosition
}

func planTopicSearch(caller TopicCaller, req TopicSearchRequest) (topicSearchPlan, error) {
	if err := topicReadTier4(caller, req.TopicRequest, req.TopicPageParams, false); err != nil {
		return topicSearchPlan{}, err
	}
	if req.CursorSupplied {
		if err := topicSearchExclusivity(req); err != nil {
			return topicSearchPlan{}, err
		}
		c, err := DecodeTopicSearchCursor(req.Cursor)
		if err != nil {
			return topicSearchPlan{}, ErrTopicCursorInvalid
		}
		owner, ok := topicCursorActingOwner(caller, c.TopicCursorBinding)
		if !ok {
			return topicSearchPlan{}, ErrTopicCursorInvalid
		}
		return topicSearchPlan{
			owner: owner, admin: caller.IsAdmin(),
			paging: topicPaging{k: c.K, maxTotal: c.MaxTotal, delivered: c.Delivered},
			mode:   c.Mode, text: c.Text,
			allTopics: c.AllTopics, byNumber: !c.AllTopics, number: c.TopicNumber,
			resume: true,
			after:  store.TopicLexicalPosition{Score: c.LastScore(), FoldedKey: c.LastKey, Position: c.LastPosition},
		}, nil
	}

	pending, err := caller.Target(req.targeting())
	if err != nil {
		return topicSearchPlan{}, err
	}
	// Tier 5, in documented order: text, key, mode, k, max_total, owner, intent.
	mode := TopicSearchDefaultMode
	if req.ModeSupplied {
		mode = req.Mode
	}
	switch {
	case !req.TextSupplied || strings.TrimSpace(req.Text) == "":
		return topicSearchPlan{}, ErrTopicTextRequired
	case !utf8.ValidString(req.Text):
		return topicSearchPlan{}, ErrTopicTextInvalidUTF8
	case topicSearchUsesEmbedding(mode) && len(req.Text) > TopicEmbeddingBound:
		return topicSearchPlan{}, TopicSearchTextTooLargeError(int64(len(req.Text)))
	}
	plan := topicSearchPlan{mode: mode, text: req.Text, allTopics: !req.KeySupplied}
	if req.KeySupplied {
		key, err := topickey.Parse(topickey.ParamKey, req.Key)
		if err != nil {
			return topicSearchPlan{}, topicKeyRefusal(err)
		}
		plan.foldedKey = key.Folded
	}
	if req.ModeSupplied && !TopicSearchModeValid(req.Mode) {
		return topicSearchPlan{}, TopicModeError(req.Mode)
	}
	paging, err := freshTopicPaging(req.TopicPageParams)
	if err != nil {
		return topicSearchPlan{}, err
	}
	paging.maxTotal = DefaultMaxTotal
	if paging, err = freshTopicBudget(paging, req.TopicPageParams); err != nil {
		return topicSearchPlan{}, err
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return topicSearchPlan{}, err
	}
	plan.owner, plan.admin, plan.paging = target.Owner(), target.ByAdmin(), paging
	return plan, nil
}

// topicKeyRefusal turns a topickey.Parse failure into its catalogue error.
func topicKeyRefusal(err error) error {
	var ke *topickey.Error
	if errors.As(err, &ke) {
		if te := TopicKeyError(ke.Rule); te != nil {
			return te
		}
	}
	return ErrTopicDatabaseUnavailable // unreachable: Parse refuses only with a rule
}

// topicSearchExclusivity is a cursor call's first tier-5 check: every
// fresh parameter supplied beside it, by MCP name in documented order.
func topicSearchExclusivity(req TopicSearchRequest) error {
	var names []string
	for _, p := range []struct {
		name     string
		supplied bool
	}{
		{"text", req.TextSupplied}, {"key", req.KeySupplied}, {"mode", req.ModeSupplied},
		{"k", req.KSupplied}, {"max_total", req.MaxTotalSupplied},
		{"owner", req.OwnerSupplied}, {"intent", req.IntentSupplied},
	} {
		if p.supplied {
			names = append(names, p.name)
		}
	}
	if len(names) > 0 {
		return TopicCursorExclusiveError(names)
	}
	return nil
}

// topicSearch runs a planned search through read, which answers one store
// lexical query. Embedding modes dispatch through topics_semantic.go.
func topicSearch(plan topicSearchPlan, read func(store.TopicLexicalQuery) (store.TopicLexicalPage, error)) (TopicSearchResult, error) {
	limit := plan.paging.limit()
	depth := plan.paging.maxTotal
	if depth < math.MaxInt64 {
		depth++
	}
	page, err := read(store.TopicLexicalQuery{
		Owner: plan.owner, AllTopics: plan.allTopics, ByNumber: plan.byNumber, TopicNumber: plan.number,
		FoldedKey: plan.foldedKey, Text: plan.text,
		Depth: depth, Take: limit + 1, Resume: plan.resume, After: plan.after,
	})
	if err != nil {
		return TopicSearchResult{}, ErrTopicDatabaseUnavailable
	}
	return topicSearchResult(plan, page)
}

// topicSearchResult applies the shared paging and cursor rules to ranked hits.
func topicSearchResult(plan topicSearchPlan, page store.TopicLexicalPage) (TopicSearchResult, error) {
	limit := plan.paging.limit()
	res := TopicSearchResult{Results: []TopicSearchRow{}}
	if !plan.allTopics {
		found := page.Found
		res.Found = &found
	}
	if !page.Found {
		return res, nil
	}
	hits, more := page.Hits, false
	if int64(len(hits)) > limit {
		hits, more = hits[:limit], true
	}
	for _, h := range hits {
		row := TopicSearchRow{Value: string(h.Bytes), Score: h.Score}
		if plan.allTopics {
			row.DisplayKey = h.DisplayKey
		}
		res.Results = append(res.Results, row)
	}
	delivered, hasMore, beyond := plan.paging.finish(len(hits), more)
	res.HasMore, res.MoreBeyondBudget = hasMore, beyond
	if hasMore {
		last := hits[len(hits)-1]
		number := page.TopicNumber
		if plan.allTopics {
			number = 0
		}
		tok, err := EncodeTopicSearchCursor(&TopicSearchCursor{
			TopicCursorBinding: topicNextBinding(plan.admin, plan.owner, true),
			AllTopics:          plan.allTopics, TopicNumber: number, Mode: plan.mode, Text: plan.text,
			K: plan.paging.k, MaxTotal: plan.paging.maxTotal, Delivered: delivered,
			LastScoreBits: math.Float64bits(last.Score), LastKey: last.FoldedKey, LastPosition: last.Position,
		})
		if err != nil {
			return TopicSearchResult{}, ErrTopicDatabaseUnavailable
		}
		res.Cursor = tok
	}
	return res, nil
}

// TopicSearch is the search operation over the open store s, the form
// serve's closure calls (see the file comment for the order).
func TopicSearch(ctx context.Context, s *store.Store, req TopicSearchRequest, opts ...TopicOption) (TopicSearchResult, error) {
	return runTopicCall(ctx, s, nil, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicSearchResult, error) {
		plan, err := planTopicSearch(caller, req)
		if err != nil {
			return TopicSearchResult{}, err
		}
		call.useSearch(plan)
		if topicSearchUsesEmbedding(plan.mode) {
			return topicSearchEmbedding(ctx, plan, cfg,
				func() (store.TopicEmbeddingState, error) { return s.ReadTopicEmbeddingState(ctx) },
				func(q store.TopicKNNQuery) (store.TopicKNNPage, error) { return s.ReadTopicKNN(ctx, q) })
		}
		return topicSearch(plan, func(q store.TopicLexicalQuery) (store.TopicLexicalPage, error) {
			return s.ReadTopicLexical(ctx, q)
		})
	})
}

// TopicSearchStateDir is the search operation over the database of
// stateDir, the form the one-shot CLI calls. Its search read is read-only; a
// missing database reads as an empty page and is never created for logging.
func TopicSearchStateDir(ctx context.Context, stateDir string, req TopicSearchRequest, opts ...TopicOption) (TopicSearchResult, error) {
	return runTopicCall(ctx, nil, &stateDir, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicSearchResult, error) {
		plan, err := planTopicSearch(caller, req)
		if err != nil {
			return TopicSearchResult{}, err
		}
		call.useSearch(plan)
		if topicSearchUsesEmbedding(plan.mode) {
			return topicSearchEmbedding(ctx, plan, cfg,
				func() (store.TopicEmbeddingState, error) { return store.ReadTopicEmbeddingStateFromDir(ctx, stateDir) },
				func(q store.TopicKNNQuery) (store.TopicKNNPage, error) {
					return store.ReadTopicKNNStateDir(ctx, stateDir, q)
				})
		}
		return topicSearch(plan, func(q store.TopicLexicalQuery) (store.TopicLexicalPage, error) {
			return store.ReadTopicLexicalStateDir(ctx, stateDir, q)
		})
	})
}

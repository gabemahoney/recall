package core

// Every Topic entry passes through runTopicCall, which captures entry time,
// runs tiers 2 and 3 once, and logs only after the final outcome, outside the
// operation's committed or rolled-back Topic transactions (no TopicTx record
// or batch spacing). Logging defaults on and never changes a result or error.
// Success and tiers 4–9 log; tiers 1–3 and database failures never do. Admin
// under DeploymentConfigError never logs, including a successful call.
//
// Topic rows are exactly those with a companion row. The companion holds
// only submitted key, into_key, from_key, aliases, in that deterministic JSON
// order; presence includes empty strings and lists. HTML escaping is off;
// invalid UTF-8 becomes U+FFFD in the log only. Per-call-limit refusals use
// {}. Any otherwise-loggable refusal with alias input over the per-call
// limit also uses {}, including earlier tiers: the bounded accumulator has
// discarded those bytes, and logging must not retain them or change error
// precedence. Embedding-bound refusals keep their parameters. Values, owner
// text, cursor text and the declaration never enter rows or diagnostics;
// diagnostics also never contain keys, aliases or query text.
//
// Search text is submitted fresh text only; mode is effective when valid,
// otherwise submitted. Paged operations log their used k and has_more;
// refusals use submitted/default k, or NULL for an unusable cursor without
// submitted k, and false has_more. Reads count delivered rows; add/remove
// count submitted values, alias calls count submitted aliases, delete/merge
// count zero, usage counts NULL, and every refusal counts zero. Intent uses
// normalizeIntent. Unrelated columns remain NULL; there are no query_results.
// Each call mints a fresh, never-rendered id and records entry-to-outcome
// latency and unix seconds. Log failures produce at most one diagnostic line.
//
// CLI work reads through read-only opens and logging never creates a DB.
// Reuse its operation's writer when present; otherwise open a writer only
// for a database that existed at entry. A refusal into a database created by
// that same call is skipped; successful work that created a database can log.
// The existence check is the same helper the message refusal path uses.
//
// When adding an operation or search mode, extend this shared step and add a
// row to the shared query-log test table.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topicwritecontrol"
)

// Topic operation names are their MCP tool names without recall_.
const (
	TopicOperationUsage       = "topic_usage"
	TopicOperationAdd         = "topic_add"
	TopicOperationRemove      = "topic_remove"
	TopicOperationDelete      = "topic_delete"
	TopicOperationGet         = "topic_get"
	TopicOperationList        = "topic_list"
	TopicOperationOwners      = "topic_owners"
	TopicOperationSearch      = "topic_search"
	TopicOperationAliasAdd    = "topic_alias_add"
	TopicOperationAliasRemove = "topic_alias_remove"
	TopicOperationMerge       = "topic_merge"
)

// topicLogParams is deliberately an allowlist, in the documented JSON order.
type topicLogParams struct {
	Key     *string   `json:"key,omitempty"`
	IntoKey *string   `json:"into_key,omitempty"`
	FromKey *string   `json:"from_key,omitempty"`
	Aliases *[]string `json:"aliases,omitempty"`
}

type topicQueryCall struct {
	cfg              topicConfig
	entry            time.Time
	store            *store.Store
	closeStore       bool
	stateDir         *string
	existed          bool
	rec              store.TopicQueryLogRecord
	params           topicLogParams
	perCallRefusal   string
	aliasesOverLimit bool
}

// runTopicCall is the common preamble and finalizer for both forms of all
// eleven operations. work starts only after successful classification.
func runTopicCall[R TopicResult](ctx context.Context, s *store.Store, stateDir *string, req interface{ topicRequest() TopicRequest }, opts []TopicOption,
	work func(topicConfig, TopicCaller, *topicQueryCall) (R, error)) (result R, err error) {
	entry := time.Now()
	cfg := newTopicConfig(opts)
	if (stateDir == nil && s == nil) || cfg.databaseDown(ctx) {
		return result, ErrTopicDatabaseUnavailable
	}
	common := req.topicRequest()
	call := &topicQueryCall{cfg: cfg, entry: entry, store: s, stateDir: stateDir}
	// Capture original existence before classification or the operation can open
	// a writer. This is the same non-creating check as message refusal logging.
	if stateDir != nil && !cfg.loggingDisabled {
		call.existed = databaseExists(*stateDir)
	}
	var caller TopicCaller
	if stateDir == nil {
		caller, err = cfg.deployment.ClassifyTopicCaller(ctx, s, common.Caller)
	} else {
		caller, err = cfg.deployment.ClassifyTopicCallerStateDir(ctx, *stateDir, common.Caller)
	}
	if err != nil {
		return result, err
	}
	defer func() {
		if call.closeStore {
			_ = call.store.Close()
		}
	}()
	if !cfg.loggingDisabled {
		call.capture(req)
	}
	result, err = work(cfg, caller, call)
	if err == nil {
		if controlErr := topicwritecontrol.Complete(ctx); controlErr != nil {
			var zero R
			result, err = zero, ErrTopicDatabaseUnavailable
		}
	}
	call.finish(ctx, caller, result, err)
	return result, err
}

func (call *topicQueryCall) capture(req any) {
	var common TopicRequest
	rec := &call.rec
	var pg *TopicPageParams
	var aliases *TopicValueInput
	var aliasesSupplied bool
	key := func(value string, supplied bool) {
		if supplied {
			call.params.Key = &value
		}
	}
	values := func(input *TopicValueInput) {
		if input != nil {
			rec.ResultCount = sql.NullInt64{Int64: input.Count(), Valid: true}
			if input.OverLimit() {
				call.perCallRefusal = TopicValuesOverCallLimitError(input.Total()).Error()
			} else if input.OverItemLimit() {
				call.perCallRefusal = TopicValuesOverItemLimitError(input.Count()).Error()
			}
		}
	}
	switch r := req.(type) {
	case TopicRequest:
		common, rec.Operation = r, TopicOperationUsage
	case TopicAddRequest:
		common, rec.Operation = r.TopicRequest, TopicOperationAdd
		key(r.Key, r.KeySupplied)
		values(r.Values)
	case TopicRemoveRequest:
		common, rec.Operation = r.TopicRequest, TopicOperationRemove
		key(r.Key, r.KeySupplied)
		values(r.Values)
	case TopicDeleteRequest:
		common, rec.Operation = r.TopicRequest, TopicOperationDelete
		key(r.Key, r.KeySupplied)
	case TopicGetRequest:
		common, rec.Operation, pg = r.TopicRequest, TopicOperationGet, &r.TopicPageParams
		key(r.Key, r.KeySupplied)
	case TopicListRequest:
		common, rec.Operation, pg = r.TopicRequest, TopicOperationList, &r.TopicPageParams
	case TopicOwnersRequest:
		common, rec.Operation, pg = r.TopicRequest, TopicOperationOwners, &r.TopicPageParams
	case TopicSearchRequest:
		common, rec.Operation, pg = r.TopicRequest, TopicOperationSearch, &r.TopicPageParams
		key(r.Key, r.KeySupplied)
		if !r.CursorSupplied && r.TextSupplied {
			rec.Text = sql.NullString{String: r.Text, Valid: true}
		}
		mode := TopicSearchDefaultMode
		if r.ModeSupplied {
			mode = r.Mode
		}
		rec.Mode = sql.NullString{String: mode, Valid: true}
	case TopicAliasAddRequest:
		common, rec.Operation, aliases = r.TopicRequest, TopicOperationAliasAdd, r.Aliases
		key(r.Key, r.KeySupplied)
		aliasesSupplied = r.AliasesSupplied
	case TopicAliasRemoveRequest:
		common, rec.Operation, aliases = r.TopicRequest, TopicOperationAliasRemove, r.Aliases
		key(r.Key, r.KeySupplied)
		aliasesSupplied = r.AliasesSupplied
	case TopicMergeRequest:
		common, rec.Operation = r.TopicRequest, TopicOperationMerge
		if r.IntoKeySupplied {
			call.params.IntoKey = &r.IntoKey
		}
		if r.FromKeySupplied {
			call.params.FromKey = &r.FromKey
		}
	}
	if common.IntentSupplied {
		rec.Intent = normalizeIntent(common.Intent)
	}
	if aliases == nil && aliasesSupplied {
		items := []string{}
		call.params.Aliases = &items
	}
	if aliases != nil {
		rec.ResultCount = sql.NullInt64{Int64: aliases.Count(), Valid: true}
		call.aliasesOverLimit = aliases.OverLimit() || aliases.OverItemLimit()
		if !call.aliasesOverLimit {
			items := []string{}
			for _, item := range aliases.Items() {
				items = append(items, string(item))
			}
			if aliasesSupplied || aliases.Count() > 0 {
				call.params.Aliases = &items
			}
		}
	}
	if rec.Operation != TopicOperationUsage {
		rec.ResultCount.Valid = true
	}
	if pg != nil {
		rec.HasMore.Valid = true
		if pg.KSupplied {
			rec.K = sql.NullInt64{Int64: pg.K, Valid: true}
		} else if !pg.CursorSupplied {
			rec.K = sql.NullInt64{Int64: DefaultK, Valid: true}
		}
	}
}

// usePaging records resolved plan facts without copying any cursor or owner.
func (call *topicQueryCall) usePaging(p topicPaging) {
	call.rec.K = sql.NullInt64{Int64: int64(p.k), Valid: true}
}

// useSearch records only the loggable facts of a validated search plan.
func (call *topicQueryCall) useSearch(plan topicSearchPlan) {
	call.usePaging(plan.paging)
	call.rec.Mode = sql.NullString{String: plan.mode, Valid: true}
}

func (call *topicQueryCall) finish(ctx context.Context, caller TopicCaller, result TopicResult, outcome error) {
	if call.cfg.loggingDisabled || (!caller.IsOwner() && !caller.IsAdmin()) ||
		(caller.IsAdmin() && call.cfg.deployment.Kind == DeploymentConfigError) {
		return
	}
	rec := call.rec
	if outcome != nil {
		tier, ok := TopicErrorTier(outcome)
		if !errors.Is(outcome, ErrTopicQueryTooLong) && (!ok || tier < TopicTierAdmin || tier > TopicTierCap) {
			return
		}
		rec.Refused = true
		rec.RefusalReason = sql.NullString{String: outcome.Error(), Valid: true}
		rec.ResultCount = sql.NullInt64{Valid: true}
		rec.HasMore.Bool = false
		if call.aliasesOverLimit || outcome.Error() == call.perCallRefusal {
			call.params = topicLogParams{}
		}
	} else {
		switch r := result.(type) {
		case TopicGetResult:
			rec.ResultCount.Int64, rec.HasMore.Bool = int64(len(r.Results)), r.HasMore
		case TopicListResult:
			rec.ResultCount.Int64, rec.HasMore.Bool = int64(len(r.Results)), r.HasMore
		case TopicOwnersResult:
			rec.ResultCount.Int64, rec.HasMore.Bool = int64(len(r.Results)), r.HasMore
		case TopicSearchResult:
			rec.ResultCount.Int64, rec.HasMore.Bool = int64(len(r.Results)), r.HasMore
		}
	}
	// A refused write may have opened a new, empty migrated DB for its own
	// checks; it must not turn that DB into a refusal-log destination.
	if call.stateDir != nil && !call.existed && (rec.Refused || call.store == nil) {
		return
	}
	rec.RequestID, rec.Timestamp = newRequestID(), call.entry.Unix()
	surface := call.cfg.surface
	if surface == "" {
		surface = SurfaceDirect
	}
	rec.Surface = string(surface)
	rec.LatencyMS = time.Since(call.entry).Milliseconds()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	// The allowlist has only strings and a string slice, so encoding cannot fail.
	_ = enc.Encode(call.params)
	rec.TopicParamsJSON = string(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
	if call.store == nil {
		s, err := store.Open(*call.stateDir)
		if err != nil {
			noteLogFailure(call.cfg.queryLogDiag, "insert topic", rec.RequestID, err)
			return
		}
		defer func() { _ = s.Close() }()
		swallowInsertTopicQueryLog(ctx, s, call.cfg, rec)
		return
	}
	swallowInsertTopicQueryLog(ctx, call.store, call.cfg, rec)
}

// This observer cannot propagate a log failure into an operation's outcome.
func swallowInsertTopicQueryLog(ctx context.Context, s *store.Store, cfg topicConfig, rec store.TopicQueryLogRecord) {
	if err := s.InsertTopicQueryLog(ctx, rec); err != nil {
		noteLogFailure(cfg.queryLogDiag, "insert topic", rec.RequestID, err)
	}
}

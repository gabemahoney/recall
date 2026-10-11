package core

// Poster record reads: get one poster and list posters (SR-8.1–SR-8.5).
//
// This is the ONE implementation behind `recall poster get|list` and
// `recall_poster_get|list`; the bindings only parse and render. The CLI
// reaches it through PosterGetStateDir / PosterListStateDir (so
// cmd/recall never imports internal/store); serve's MCP closures call
// PosterGet / PosterList with the resident store handle.
//
// # Open records (SR-8.3)
//
// Poster records are not private: visibility protects only message
// content and conversation membership, and Topics are private to their
// owner. These entry points therefore
// take no caller and no Visibility, and never refuse on identity or on
// configuration state. They are deliberately off every gate the message
// reads pass through: no access gate (access.go), no deployment
// resolution (deployment.go), no availability gate, no connectors.yaml
// load. They write no query_log row and mint no request_id (SR-8.1), so
// they are served whenever the database is readable, whatever the state
// of the embedder, chunker, connectors or an upgrade. The record
// carries no message-derived data (SR-8.2).
//
// # Validation
//
// ValidatePosterID and ValidatePosterListRequest are the pre-read
// checks, exposed so each binding can reject before calling in; the
// entry points run the same checks themselves, so a binding that skips
// them still cannot get an invalid request served. Validation failures
// are *PosterValidationError or *PosterCursorConflictError, both
// matching ErrPosterValidation; parameters are named canonically
// (PosterParam, the MCP spelling) so each binding renders them in its
// own spelling. An unknown well-formed ID is *PosterNotFoundError, a
// core result rather than a validation failure.
//
// # Pagination (SR-8.4)
//
// The shared contract, unchanged: k defaults to DefaultK (max MaxK),
// max_total to DefaultMaxTotal, one poster is one result, has_more and
// more_beyond_budget as on the query page, cursor absent on the final
// page. The sort is poster ID ascending, bytewise, with resume strictly
// after the last delivered ID, so a chain never repeats or skips a
// poster. The filters, k and max_total are frozen in the poster-list
// cursor (cursor.go), which only the poster list accepts (SR-8.8).

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
)

// PosterPrivacyClause is the one wording of the privacy clause every
// poster help text and poster tool description carries (SR-8.3,
// SR-15.2): what visibility protects, and that Topics are private to
// their owner. The CLI's poster help (cmd/recall) and the MCP poster
// tool descriptions (internal/mcp) both read it from here.
const PosterPrivacyClause = "visibility protects only message content and conversation membership, " +
	"and Topics are private to their owner"

// PosterNotPrivateSentence is the closing sentence of the poster list,
// get and lookup help texts and tool descriptions.
const PosterNotPrivateSentence = "Poster records are not private: " + PosterPrivacyClause + "."

// PosterRecord is the SR-8.2 poster record, the shared result struct of
// poster get and of every poster-list result.
type PosterRecord struct {
	// ID is the poster ID `<instance>:<native-id>`.
	ID string `json:"id"`
	// CurrentName is the current name; nil (JSON null) when unknown.
	CurrentName *string `json:"current_name"`
	// Names is every accrued name in first-seen sequence order; never
	// nil (an empty list is []).
	Names []PosterNameEntry `json:"names"`
	// IsBot and Gone are tri-state: nil (JSON null) when unknown. Both
	// keys are always present.
	IsBot *bool `json:"is_bot"`
	Gone  *bool `json:"gone"`
	// SourceIdentities is the poster's linked source identities: exactly
	// [ID] today (cross-source linking is deferred).
	SourceIdentities []string `json:"source_identities"`
}

// PosterNameEntry is one accrued name of a poster. The times are
// recall's observation times in UTC, serialized as RFC 3339.
type PosterNameEntry struct {
	Name      string    `json:"name"`
	FirstSeen time.Time `json:"first_seen"`
	LastSeen  time.Time `json:"last_seen"`
	// Current is true on the current name only, and false on every
	// entry when the poster has no current name.
	Current bool `json:"current"`
}

// PosterPage is one page of the poster list. Field names and semantics
// are the query page's (Page): Results is never nil, HasMore and
// MoreBeyondBudget are on every page, and NextCursor is absent on the
// final page. It has no request_id and no total_matching.
type PosterPage struct {
	Results          []PosterRecord `json:"results"`
	HasMore          bool           `json:"has_more"`
	MoreBeyondBudget bool           `json:"more_beyond_budget"`
	NextCursor       *string        `json:"cursor,omitempty"`
}

// PosterListRequest is the poster-list request. Every fresh parameter
// is a pointer so presence is tracked: nil is absent. A continuation
// (non-empty Cursor) takes every value from the cursor and must carry
// no fresh parameter.
type PosterListRequest struct {
	// Bot filters on the bot flag; nil means no bot filter.
	Bot *bool
	// Source filters on the connector instance name; nil means no
	// filter. An explicitly empty value is a validation error.
	Source *string
	// IncludeGone keeps gone posters; nil means the default, true.
	IncludeGone *bool
	// K is the page size; nil means DefaultK.
	K *int
	// MaxTotal is the chain's delivery budget; nil means
	// DefaultMaxTotal.
	MaxTotal *int
	// Cursor resumes a chain; empty means a fresh list.
	Cursor string
}

// PosterParam names a poster-operation parameter in its canonical
// spelling, the MCP parameter name. Bindings map it to their own
// spelling (the CLI's kebab-case flags, the positional <poster-id>).
type PosterParam string

const (
	PosterParamPosterID    PosterParam = "poster_id"
	PosterParamBot         PosterParam = "bot"
	PosterParamSource      PosterParam = "source"
	PosterParamIncludeGone PosterParam = "include_gone"
	PosterParamK           PosterParam = "k"
	PosterParamMaxTotal    PosterParam = "max_total"
	PosterParamCursor      PosterParam = "cursor"
)

// PosterListFreshParams returns the poster list's fresh parameters in
// canonical order: exactly the set that may not accompany a cursor.
// Global and environment inputs (--json, --state-dir, caller
// declaration) are not parameters of the operation and never appear.
func PosterListFreshParams() []PosterParam {
	return []PosterParam{
		PosterParamBot,
		PosterParamSource,
		PosterParamIncludeGone,
		PosterParamK,
		PosterParamMaxTotal,
	}
}

// FreshParamsPresent returns the fresh parameters r carries, in the
// order of PosterListFreshParams.
func (r PosterListRequest) FreshParamsPresent() []PosterParam {
	var out []PosterParam
	for _, p := range PosterListFreshParams() {
		var present bool
		switch p {
		case PosterParamBot:
			present = r.Bot != nil
		case PosterParamSource:
			present = r.Source != nil
		case PosterParamIncludeGone:
			present = r.IncludeGone != nil
		case PosterParamK:
			present = r.K != nil
		case PosterParamMaxTotal:
			present = r.MaxTotal != nil
		}
		if present {
			out = append(out, p)
		}
	}
	return out
}

// ErrPosterValidation is matched (errors.Is) by every poster-operation
// validation failure: *PosterValidationError and
// *PosterCursorConflictError.
var ErrPosterValidation = errors.New("core: invalid poster request")

// PosterValidationError rejects one parameter of a poster operation
// before any read. Error() is "<param>: <reason>" in canonical
// spelling; bindings needing their own spelling use Param and Reason.
type PosterValidationError struct {
	Param  PosterParam
	Reason string
	// Err is the underlying cause, when there is one (an ident
	// sentinel for a malformed poster ID).
	Err error
}

func (e *PosterValidationError) Error() string { return string(e.Param) + ": " + e.Reason }
func (e *PosterValidationError) Unwrap() error { return e.Err }

// Is reports whether target is ErrPosterValidation.
func (e *PosterValidationError) Is(target error) bool { return target == ErrPosterValidation }

// PosterCursorConflictError rejects a continuation that also carries
// fresh parameters. Offenders lists every one present, in the order of
// PosterListFreshParams.
type PosterCursorConflictError struct {
	Offenders []PosterParam
}

func (e *PosterCursorConflictError) Error() string {
	names := make([]string, len(e.Offenders))
	for i, p := range e.Offenders {
		names[i] = string(p)
	}
	return "cursor is exclusive with fresh parameters; remove: " + strings.Join(names, ", ")
}

// Is reports whether target is ErrPosterValidation.
func (e *PosterCursorConflictError) Is(target error) bool { return target == ErrPosterValidation }

// ErrPosterNotFound is wrapped by PosterNotFoundError.
var ErrPosterNotFound = errors.New("core: poster not found")

// PosterNotFoundError is poster get's result for a well-formed ID that
// names no poster. The text names the requested ID (SR-8.5).
type PosterNotFoundError struct {
	ID string
}

func (e *PosterNotFoundError) Error() string { return "poster not found: " + e.ID }
func (e *PosterNotFoundError) Unwrap() error { return ErrPosterNotFound }

// ValidatePosterID checks the shape of a poster ID `<instance>:<native-id>`
// (SR-1.2). A malformed ID is a *PosterValidationError naming
// PosterParamPosterID and quoting the value.
func ValidatePosterID(posterID string) error {
	if _, err := ident.ParsePosterID(posterID); err != nil {
		return &PosterValidationError{
			Param:  PosterParamPosterID,
			Reason: fmt.Sprintf("malformed poster ID %q: %v", posterID, err),
			Err:    err,
		}
	}
	return nil
}

// ValidatePosterListRequest applies the pre-read rules of the poster
// list: a continuation carries no fresh parameter
// (*PosterCursorConflictError naming every offender); otherwise k is in
// 1..MaxK, max_total is at least 1 and source, when present, is not
// empty (*PosterValidationError). The cursor itself is decoded by
// PosterList.
func ValidatePosterListRequest(req PosterListRequest) error {
	if req.Cursor != "" {
		if offenders := req.FreshParamsPresent(); len(offenders) > 0 {
			return &PosterCursorConflictError{Offenders: offenders}
		}
		return nil
	}
	if req.K != nil {
		if *req.K < 1 {
			return &PosterValidationError{Param: PosterParamK, Reason: fmt.Sprintf("must be >= 1 (got %d)", *req.K)}
		}
		if *req.K > MaxK {
			return &PosterValidationError{Param: PosterParamK, Reason: fmt.Sprintf("must be <= %d (got %d)", MaxK, *req.K)}
		}
	}
	if req.MaxTotal != nil && *req.MaxTotal < 1 {
		return &PosterValidationError{Param: PosterParamMaxTotal, Reason: fmt.Sprintf("must be >= 1 (got %d)", *req.MaxTotal)}
	}
	if req.Source != nil && *req.Source == "" {
		return &PosterValidationError{Param: PosterParamSource, Reason: "must not be empty"}
	}
	return nil
}

// PosterGet returns the record of one poster. A malformed ID is a
// *PosterValidationError; a well-formed ID naming no poster is a
// *PosterNotFoundError. It takes no caller or visibility input (SR-8.3).
func PosterGet(ctx context.Context, s *store.Store, posterID string) (PosterRecord, error) {
	if err := ValidatePosterID(posterID); err != nil {
		return PosterRecord{}, err
	}
	p, err := s.GetPoster(ctx, posterID)
	if errors.Is(err, store.ErrNotFound) {
		return PosterRecord{}, &PosterNotFoundError{ID: posterID}
	}
	if err != nil {
		return PosterRecord{}, fmt.Errorf("core.PosterGet: %w", err)
	}
	return posterRecordFrom(p), nil
}

// PosterGetStateDir validates posterID, opens the store for stateDir,
// runs PosterGet and closes: the CLI's seam, so cmd/recall never
// imports internal/store. A malformed ID is rejected before the store
// is opened.
func PosterGetStateDir(ctx context.Context, stateDir, posterID string) (PosterRecord, error) {
	if err := ValidatePosterID(posterID); err != nil {
		return PosterRecord{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return PosterRecord{}, err
	}
	defer func() { _ = s.Close() }()
	return PosterGet(ctx, s, posterID)
}

// PosterList returns one page of the poster list. A fresh request is
// validated and its resolved filters, k and max_total are frozen in the
// next cursor; a continuation takes everything from its cursor, which
// must be a poster-list cursor (any other is a *CursorError). It takes
// no caller or visibility input (SR-8.3).
func PosterList(ctx context.Context, s *store.Store, req PosterListRequest) (*PosterPage, error) {
	if err := ValidatePosterListRequest(req); err != nil {
		return nil, err
	}
	var st PosterListCursor
	if req.Cursor != "" {
		p, err := DecodePosterListCursor(req.Cursor)
		if err != nil {
			return nil, err
		}
		st = *p
	} else {
		st = freshPosterListState(req)
	}

	// Every issued cursor has Delivered < MaxTotal (one is issued only
	// while the budget allows another page, and the decoder rejects any
	// other), so quota >= 1 here.
	quota := st.MaxTotal - st.Delivered
	pageSize := st.K
	if quota < pageSize {
		pageSize = quota
	}
	filter := store.PosterListFilter{IsBot: st.Bot, Instance: st.Source, ExcludeGone: !st.IncludeGone}
	posters, more, err := s.ListPosters(ctx, filter, st.After, pageSize)
	if err != nil {
		return nil, fmt.Errorf("core.PosterList: %w", err)
	}

	page := &PosterPage{Results: make([]PosterRecord, 0, len(posters))}
	for _, p := range posters {
		page.Results = append(page.Results, posterRecordFrom(p))
	}
	delivered := st.Delivered + len(posters)
	// As on the query page: a next page exists only while matching
	// posters remain AND the budget allows another; a chain the budget
	// cut says so on its terminal page.
	page.HasMore = more && delivered < st.MaxTotal
	page.MoreBeyondBudget = more && delivered >= st.MaxTotal
	if page.HasMore {
		next := st
		next.Delivered = delivered
		next.After = posters[len(posters)-1].ID
		tok, err := EncodePosterListCursor(&next)
		if err != nil {
			return nil, fmt.Errorf("core.PosterList: encode cursor: %w", err)
		}
		page.NextCursor = &tok
	}
	return page, nil
}

// PosterListStateDir validates req, opens the store for stateDir, runs
// PosterList and closes: the CLI's seam, mirroring QueryPageStateDir
// without its access gate, visibility decision or query-log wiring. A
// request failing validation is rejected before the store is opened.
func PosterListStateDir(ctx context.Context, stateDir string, req PosterListRequest) (*PosterPage, error) {
	if err := ValidatePosterListRequest(req); err != nil {
		return nil, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	return PosterList(ctx, s, req)
}

// freshPosterListState resolves a validated fresh request into the
// chain state page 1 starts from.
func freshPosterListState(req PosterListRequest) PosterListCursor {
	st := PosterListCursor{
		IncludeGone: true,
		K:           DefaultK,
		MaxTotal:    DefaultMaxTotal,
	}
	if req.Bot != nil {
		b := *req.Bot
		st.Bot = &b
	}
	if req.Source != nil {
		st.Source = *req.Source
	}
	if req.IncludeGone != nil {
		st.IncludeGone = *req.IncludeGone
	}
	if req.K != nil {
		st.K = *req.K
	}
	if req.MaxTotal != nil {
		st.MaxTotal = *req.MaxTotal
	}
	return st
}

// posterRecordFrom maps a stored poster to its SR-8.2 record.
func posterRecordFrom(p store.Poster) PosterRecord {
	rec := PosterRecord{
		ID:               p.ID,
		Names:            make([]PosterNameEntry, 0, len(p.Names)),
		IsBot:            p.IsBot,
		Gone:             p.Gone,
		SourceIdentities: []string{p.ID},
	}
	if p.CurrentName != "" {
		name := p.CurrentName
		rec.CurrentName = &name
	}
	for _, n := range p.Names {
		rec.Names = append(rec.Names, PosterNameEntry{
			Name:      n.Name,
			FirstSeen: n.FirstSeen.UTC(),
			LastSeen:  n.LastSeen.UTC(),
			Current:   p.CurrentName != "" && n.Name == p.CurrentName,
		})
	}
	return rec
}

package core

// Poster name lookup (SR-8.1, SR-8.3, SR-8.6, SR-8.8).
//
// This is the ONE implementation behind `recall poster lookup` and
// `recall_poster_lookup`; the bindings only parse and render. The CLI
// reaches it through PosterLookupStateDir (so cmd/recall never imports
// internal/store or internal/namematch); serve's MCP closure calls
// PosterLookup with the resident store handle.
//
// # Open records (SR-8.3)
//
// Lookup takes no caller and no Visibility, and is off every gate the
// message reads pass through, exactly as poster list and get are
// (poster_read.go): no access gate, no deployment resolution, no
// availability gate, no connectors.yaml load, no query_log row and no
// request_id. It is served whenever the database is readable. Whatever
// caller-declaration input a binding accepts has no effect here.
//
// # Ranking
//
// One page reads every accrued name (store.LookupNames; in exact mode
// the narrower store.LookupNamesExact, whose result equals filtering
// the bulk read), ranks them through namematch.Rank — the complete,
// unpaged candidate list above the threshold, ordered by score
// descending then poster ID ascending — and slices the page out of that
// list. Nothing is picked: every candidate is returned, ranked and
// paginated. The read and the ranking (rankPosterNames) are shared with
// the query poster filter's name resolution (poster_filter.go).
//
// # Validation
//
// ValidatePosterLookupRequest is the pre-read check, exposed so each
// binding can reject before calling in: a continuation carries no fresh
// parameter (*PosterCursorConflictError naming every offender), a fresh
// lookup carries a name, and k and max_total follow the shared bounds
// (*PosterValidationError). A name that is empty after normalization is
// NOT a binding check — bindings never normalize — but one fixed
// *PosterValidationError raised here only (ErrPosterLookupNameEmpty),
// before any read.
//
// # Pagination
//
// The shared contract, keyed on (score, poster ID): k defaults to
// DefaultK (max MaxK), max_total to DefaultMaxTotal, one poster is one
// result, has_more and more_beyond_budget as on the query page, cursor
// absent on the final page. The raw query, the exact flag, k, max_total,
// the delivered count and the (score, poster ID) of the last delivered
// candidate are frozen in the poster-lookup cursor (cursor.go), which
// only lookup accepts. Each page re-ranks current data and resumes
// strictly after that position, so a chain over unchanging data
// delivers every candidate once in order, including across a page
// boundary inside a group of equal scores; a poster whose names change
// mid-chain may be skipped or repeated (SR-8.6, documented).

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/gabemahoney/recall/internal/namematch"
	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/internal/store"
)

// The poster-lookup parameters beyond those poster list shares
// (PosterParamK, PosterParamMaxTotal, PosterParamCursor).
const (
	// PosterParamName is the lookup name: the MCP name parameter, the
	// CLI positional <name>.
	PosterParamName PosterParam = "name"
	// PosterParamExact is the exact-mode flag.
	PosterParamExact PosterParam = "exact"
)

// PosterLookupRequest is the poster-lookup request. Every fresh
// parameter is a pointer so presence is tracked: nil is absent. A
// continuation (non-empty Cursor) takes every value from the cursor and
// must carry no fresh parameter.
type PosterLookupRequest struct {
	// Name is the name to look up, raw (core normalizes it). Required on
	// a fresh lookup; present-but-empty-after-normalization is the
	// ErrPosterLookupNameEmpty validation error.
	Name *string
	// Exact selects exact mode; nil means the default, false.
	Exact *bool
	// K is the page size; nil means DefaultK.
	K *int
	// MaxTotal is the chain's delivery budget; nil means
	// DefaultMaxTotal.
	MaxTotal *int
	// Cursor resumes a chain; empty means a fresh lookup.
	Cursor string
}

// PosterLookupFreshParams returns poster lookup's fresh parameters in
// canonical order: exactly the set that may not accompany a cursor.
// Global and environment inputs (--json, --state-dir, caller
// declaration) are not parameters of the operation and never appear.
func PosterLookupFreshParams() []PosterParam {
	return []PosterParam{
		PosterParamName,
		PosterParamExact,
		PosterParamK,
		PosterParamMaxTotal,
	}
}

// FreshParamsPresent returns the fresh parameters r carries, in the
// order of PosterLookupFreshParams.
func (r PosterLookupRequest) FreshParamsPresent() []PosterParam {
	var out []PosterParam
	for _, p := range PosterLookupFreshParams() {
		var present bool
		switch p {
		case PosterParamName:
			present = r.Name != nil
		case PosterParamExact:
			present = r.Exact != nil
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

// PosterLookupCandidate is one ranked poster of a lookup page (SR-8.6).
type PosterLookupCandidate struct {
	// PosterID is the poster ID `<instance>:<native-id>`.
	PosterID string `json:"poster_id"`
	// MatchedName is the poster's best-matching accrued name, as stored.
	MatchedName string `json:"matched_name"`
	// MatchedNameIsCurrent reports whether MatchedName is the poster's
	// current name.
	MatchedNameIsCurrent bool `json:"matched_name_is_current"`
	// CurrentName is the poster's current name; nil (JSON null) when
	// unknown.
	CurrentName *string `json:"current_name"`
	// Score is the matched name's score in (0, 1], an exact float64:
	// the float64 nearest the matcher's exact fraction, written as the
	// shortest decimal that parses back to the same value.
	Score float64 `json:"score"`
	// MatchKind is the SR-8.6 match kind: exact, prefix, substring,
	// typo, phonetic or ngram.
	MatchKind string `json:"match_kind"`
}

// PosterLookupPage is one page of a name lookup. Field names and
// semantics are the query page's (Page): Results is never nil, HasMore
// and MoreBeyondBudget are on every page, and NextCursor is absent on
// the final page. It has no request_id, no total and no pick.
type PosterLookupPage struct {
	Results          []PosterLookupCandidate `json:"results"`
	HasMore          bool                    `json:"has_more"`
	MoreBeyondBudget bool                    `json:"more_beyond_budget"`
	NextCursor       *string                 `json:"cursor,omitempty"`
}

// posterLookupNameRequiredReason and posterLookupNameEmptyReason are the
// fixed reasons of the two name validation errors.
const (
	posterLookupNameRequiredReason = "required on a fresh lookup"
	posterLookupNameEmptyReason    = "must not be empty after normalization"
)

// ErrPosterLookupNameEmpty is wrapped by the one fixed validation error
// for a lookup name that is empty after SR-8.6 normalization (for
// example whitespace only, or a lone '@'). That error is a
// *PosterValidationError naming PosterParamName, so it also matches
// ErrPosterValidation.
var ErrPosterLookupNameEmpty = errors.New("core: poster lookup name is empty after normalization")

// errPosterLookupNameEmpty builds the fixed empty-name validation error.
func errPosterLookupNameEmpty() error {
	return &PosterValidationError{
		Param:  PosterParamName,
		Reason: posterLookupNameEmptyReason,
		Err:    ErrPosterLookupNameEmpty,
	}
}

// ValidatePosterLookupRequest applies the pre-read rules of poster
// lookup: a continuation carries no fresh parameter
// (*PosterCursorConflictError naming every offender); otherwise a name
// is present, k is in 1..MaxK and max_total is at least 1
// (*PosterValidationError). It does not normalize the name: an
// empty-after-normalization name passes here and is rejected by
// PosterLookup. The cursor itself is decoded by PosterLookup.
func ValidatePosterLookupRequest(req PosterLookupRequest) error {
	if req.Cursor != "" {
		if offenders := req.FreshParamsPresent(); len(offenders) > 0 {
			return &PosterCursorConflictError{Offenders: offenders}
		}
		return nil
	}
	if req.Name == nil {
		return &PosterValidationError{Param: PosterParamName, Reason: posterLookupNameRequiredReason}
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
	return nil
}

// PosterLookup returns one page of a name lookup. A fresh request is
// validated and its name, mode, k and max_total are frozen in the next
// cursor; a continuation takes everything from its cursor, which must
// be a poster-lookup cursor (any other is a *CursorError). A name empty
// after normalization is the ErrPosterLookupNameEmpty validation error,
// raised before any read. It takes no caller or visibility input
// (SR-8.3) and writes nothing.
func PosterLookup(ctx context.Context, s *store.Store, req PosterLookupRequest) (*PosterLookupPage, error) {
	st, form, err := resolvePosterLookup(req)
	if err != nil {
		return nil, err
	}

	cands, err := rankPosterNames(ctx, s, st.Query, form, st.Exact)
	if errors.Is(err, namematch.ErrEmptyQuery) {
		// Unreachable: resolvePosterLookup rejected an empty form with
		// the same normalization. Kept so the matcher's sentinel can
		// never surface in its own wording.
		if req.Cursor != "" {
			return nil, errPosterLookupCursorPayload()
		}
		return nil, errPosterLookupNameEmpty()
	}
	if err != nil {
		return nil, fmt.Errorf("core.PosterLookup: %w", err)
	}
	return posterLookupPage(st, cands)
}

// PosterLookupStateDir validates req, opens the store for stateDir,
// runs PosterLookup and closes: the CLI's seam, mirroring
// PosterListStateDir. A request failing validation — an
// empty-after-normalization name and an undecodable cursor included —
// is rejected before the store is opened.
func PosterLookupStateDir(ctx context.Context, stateDir string, req PosterLookupRequest) (*PosterLookupPage, error) {
	if _, _, err := resolvePosterLookup(req); err != nil {
		return nil, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	return PosterLookup(ctx, s, req)
}

// resolvePosterLookup validates req and resolves the chain state the
// page starts from, plus the query's lookup form. A fresh request's
// state is its resolved parameters with nothing delivered; a
// continuation's is its decoded cursor. An empty lookup form is the
// fixed validation error on a fresh request, and an invalid cursor
// payload on a continuation (no lookup page issues one).
func resolvePosterLookup(req PosterLookupRequest) (PosterLookupCursor, string, error) {
	if err := ValidatePosterLookupRequest(req); err != nil {
		return PosterLookupCursor{}, "", err
	}
	var st PosterLookupCursor
	if req.Cursor != "" {
		p, err := DecodePosterLookupCursor(req.Cursor)
		if err != nil {
			return PosterLookupCursor{}, "", err
		}
		st = *p
	} else {
		st = PosterLookupCursor{
			Query:    *req.Name,
			K:        DefaultK,
			MaxTotal: DefaultMaxTotal,
		}
		if req.Exact != nil {
			st.Exact = *req.Exact
		}
		if req.K != nil {
			st.K = *req.K
		}
		if req.MaxTotal != nil {
			st.MaxTotal = *req.MaxTotal
		}
	}
	// The same normalization the matcher applies to the query.
	form := namenorm.Lookup(st.Query)
	if form == "" {
		if req.Cursor != "" {
			return PosterLookupCursor{}, "", errPosterLookupCursorPayload()
		}
		return PosterLookupCursor{}, "", errPosterLookupNameEmpty()
	}
	return st, form, nil
}

// rankPosterNames is the one read-and-rank path of poster names, shared
// by poster name lookup (PosterLookup) and the query poster filter
// (ResolvePosterFilter): it reads every accrued name (store.LookupNames;
// in exact mode the narrower store.LookupNamesExact over form, whose
// result equals filtering the bulk read) and ranks them through
// namematch.Rank, returning the complete, unpaged candidate list.
// query is the raw name (Rank normalizes it); form is its lookup form
// (namenorm.Lookup), which the caller has checked is non-empty. Read
// errors and Rank's errors (namematch.ErrEmptyQuery included) are
// returned unwrapped for the caller to wrap.
func rankPosterNames(ctx context.Context, s *store.Store, query, form string, exact bool) ([]namematch.Candidate, error) {
	var (
		rows []store.LookupName
		err  error
	)
	if exact {
		rows, err = s.LookupNamesExact(ctx, form)
	} else {
		rows, err = s.LookupNames(ctx)
	}
	if err != nil {
		return nil, err
	}
	return namematch.Rank(query, exact, lookupPosters(rows))
}

// lookupPosters shapes the store rows for the matcher with two
// allocations: each row becomes a one-name poster whose name is a
// sub-slice of one shared backing array. The rows come in no particular
// order, and the matcher merges posters sharing an ID into one poster
// holding all their names, so no grouping pass is needed.
func lookupPosters(rows []store.LookupName) []namematch.Poster {
	names := make([]namematch.Name, len(rows))
	posters := make([]namematch.Poster, len(rows))
	for i := range rows {
		r := &rows[i]
		names[i] = namematch.Name{
			Display:     r.Name,
			LookupForm:  r.LookupForm,
			LastSeenSeq: r.LastSeenSeq,
			IsCurrent:   r.IsCurrent,
		}
		posters[i] = namematch.Poster{ID: r.PosterID, Names: names[i : i+1 : i+1]}
	}
	return posters
}

// posterLookupPage slices the page after st's position out of the
// complete ranked list and issues the next cursor.
func posterLookupPage(st PosterLookupCursor, cands []namematch.Candidate) (*PosterLookupPage, error) {
	start := 0
	if st.AfterID != "" {
		// cands is in (score descending, poster ID ascending) order, so
		// "strictly after the position" is false then true along it.
		start = sort.Search(len(cands), func(i int) bool {
			c := &cands[i]
			return c.Score < st.AfterScore || (c.Score == st.AfterScore && c.PosterID > st.AfterID)
		})
	}
	// Every issued cursor has Delivered < MaxTotal (one is issued only
	// while the budget allows another page, and the decoder rejects any
	// other), so quota >= 1 here.
	pageSize := st.K
	if quota := st.MaxTotal - st.Delivered; quota < pageSize {
		pageSize = quota
	}
	end := len(cands)
	if end-start > pageSize {
		end = start + pageSize
	}
	more := end < len(cands)

	page := &PosterLookupPage{Results: make([]PosterLookupCandidate, 0, end-start)}
	for i := start; i < end; i++ {
		c := &cands[i]
		out := PosterLookupCandidate{
			PosterID:             c.PosterID,
			MatchedName:          c.MatchedName,
			MatchedNameIsCurrent: c.MatchedNameIsCurrent,
			Score:                c.Score,
			MatchKind:            c.Kind.String(),
		}
		if c.CurrentName != "" {
			name := c.CurrentName
			out.CurrentName = &name
		}
		page.Results = append(page.Results, out)
	}

	delivered := st.Delivered + (end - start)
	// As on the query page: a next page exists only while candidates
	// remain AND the budget allows another; a chain the budget cut says
	// so on its terminal page.
	page.HasMore = more && delivered < st.MaxTotal
	page.MoreBeyondBudget = more && delivered >= st.MaxTotal
	if page.HasMore {
		last := &cands[end-1]
		next := st
		next.Delivered = delivered
		next.AfterScore = last.Score
		next.AfterID = last.PosterID
		tok, err := EncodePosterLookupCursor(&next)
		if err != nil {
			return nil, fmt.Errorf("core.PosterLookup: encode cursor: %w", err)
		}
		page.NextCursor = &tok
	}
	return page, nil
}

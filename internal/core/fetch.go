package core

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/store"
)

// FetchFreshParams lists the parameters exclusive with a fetch cursor. Caller
// declaration and presentation options are environment, not fresh parameters.
func FetchFreshParams() []PosterParam { return []PosterParam{PosterParamIDs} }

// FreshParamsPresent reports supplied IDs, including an explicitly empty list.
func (r FetchRequest) FreshParamsPresent() []PosterParam {
	if r.IDs != nil {
		return FetchFreshParams()
	}
	return nil
}

// ValidateFetchRequest applies exclusivity, presence, supplied count (before
// de-duplication), then range in input order. Bindings call it before deployment
// work; core calls it again after the access gate. Cursor decoding is separate.
func ValidateFetchRequest(req FetchRequest) error {
	if req.Cursor != "" {
		if offenders := req.FreshParamsPresent(); len(offenders) > 0 {
			return &PosterCursorConflictError{Offenders: offenders}
		}
		return nil
	}
	if req.IDs == nil {
		return &PosterValidationError{Param: PosterParamIDs, Reason: membershipPositionalRequiredReason}
	}
	if n := len(*req.IDs); n < 1 || n > MaxFetchIDs {
		return &PosterValidationError{Param: PosterParamIDs, Reason: fmt.Sprintf("must list 1 to %d IDs (got %d)", MaxFetchIDs, n)}
	}
	for _, id := range *req.IDs {
		if id < 1 {
			return &PosterValidationError{Param: PosterParamIDs, Reason: fmt.Sprintf("must be >= 1 (got %d)", id)}
		}
	}
	return nil
}

// Fetch reads full stored text under the current caller's visibility. The
// shared access gate runs before the missing-decision check, validation, cursor
// decoding and the fetch read. This operation has no availability gate, request
// ID or query-log write.
func Fetch(ctx context.Context, s *store.Store, req FetchRequest, vis Visibility) (*FetchResponse, error) {
	vis, _, err := accessDecision(ctx, storeRecords(s), req.Caller, vis, nil)
	if err != nil {
		return nil, err
	}
	restriction, err := vis.StoreRestriction()
	if err != nil {
		return nil, err
	}
	state, err := resolveFetch(req)
	if err != nil {
		return nil, err
	}
	return fetchResponse(ctx, s, state, restriction)
}

// FetchStateDir is Fetch over a state directory, for the CLI. Only the access
// gate's read-only resolution may open the database before every check passes;
// a refusal, invalid request or invalid cursor creates and writes nothing here.
func FetchStateDir(ctx context.Context, stateDir string, req FetchRequest, vis Visibility) (response *FetchResponse, err error) {
	vis, _, err = accessDecisionStateDir(ctx, stateDir, req.Caller, vis, nil)
	if err != nil {
		return nil, err
	}
	restriction, err := vis.StoreRestriction()
	if err != nil {
		return nil, err
	}
	state, err := resolveFetch(req)
	if err != nil {
		return nil, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("core.Fetch: open store: %w", err)
	}
	defer func() {
		if closeErr := s.Close(); closeErr != nil {
			response = nil
			err = errors.Join(err, fmt.Errorf("core.Fetch: close store: %w", closeErr))
		}
	}()
	return fetchResponse(ctx, s, state, restriction)
}

func resolveFetch(req FetchRequest) (FetchCursor, error) {
	if err := ValidateFetchRequest(req); err != nil {
		return FetchCursor{}, err
	}
	if req.Cursor != "" {
		state, err := DecodeFetchCursor(req.Cursor)
		if err != nil {
			return FetchCursor{}, err
		}
		return *state, nil
	}
	state := FetchCursor{IDs: make([]int64, 0, len(*req.IDs))}
	seen := make(map[int64]bool, len(*req.IDs))
	for _, id := range *req.IDs {
		if !seen[id] {
			state.IDs = append(state.IDs, id)
			seen[id] = true
		}
	}
	return state, nil
}

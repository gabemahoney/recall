package core

// Query poster filter: resolution and the matched-poster wire type
// (SR-9.1).
//
// `recall query --poster <value>` and `poster` on recall_query select the
// messages written by every poster the value resolves to. This file is
// the ONE resolution: a value equal (bytewise) to an existing poster ID
// selects that poster alone; any other value is a name, resolved in exact
// mode (SR-8.6) over every accrued name of every poster, selecting every
// poster holding a matching name. Normalization and matching are poster
// name lookup's (rankPosterNames, shared with poster_lookup.go); there is
// no second implementation.
//
// # Open records (SR-8.3, SR-12.1)
//
// Resolution reads poster records only, never a message table, and takes
// no caller and no Visibility: every caller state (none, refused,
// accepted, admin) gets the same list. Messages are still filtered by
// visibility on every query leg; only the poster set is caller-blind. No
// exported entry point here returns message-derived data.
//
// # Shape
//
// The result is the complete list, never one page, ordered by poster ID
// ascending, bytewise (the order of exact-mode lookup, whose candidates
// all score the same). A name match reports the stored accrued name the
// lookup tie rule chose (never the normalized query); an ID match
// reports a null matched name. No match is an empty list, not an error.
//
// # Validation
//
// A value that is empty after normalization (whitespace only, a lone
// '@', the empty string) is the one validation error,
// ErrPosterFilterEmpty wrapped in a *PosterValidationError naming
// PosterParamPoster. ValidatePosterFilter exposes it so each binding
// rejects before calling in, and NewFilter applies it too. A present but
// empty value is never "filter unused".

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/internal/store"
)

// PosterParamPoster is the query poster filter parameter: the MCP poster
// property, the CLI --poster flag.
const PosterParamPoster PosterParam = "poster"

// ErrPosterFilterEmpty is wrapped by the one validation error of the
// query poster filter: a value that is empty after SR-8.6 normalization.
// That error is a *PosterValidationError naming PosterParamPoster, so it
// also matches ErrPosterValidation.
var ErrPosterFilterEmpty = errors.New("core: poster filter is empty after normalization")

// posterFilterEmptyReason is the fixed reason of the empty-value error,
// the same wording as poster lookup's empty name.
const posterFilterEmptyReason = posterLookupNameEmptyReason

// MatchedPoster is one poster a query's poster filter resolved to: an
// entry of a page's matched_posters (SR-9.1).
type MatchedPoster struct {
	// PosterID is the poster ID `<instance>:<native-id>`.
	PosterID string `json:"poster_id"`
	// MatchedName is the stored accrued name the value matched, chosen by
	// exact-mode lookup's tie rule; nil (JSON null) when the value matched
	// the poster ID.
	MatchedName *string `json:"matched_name"`
	// CurrentName is the poster's current name; nil (JSON null) when
	// unknown.
	CurrentName *string `json:"current_name"`
}

// ValidatePosterFilter checks a query poster filter value: one that is
// empty after SR-8.6 normalization is the fixed *PosterValidationError
// naming PosterParamPoster (wrapping ErrPosterFilterEmpty). Any other
// value is valid; it may still match no poster. It reads nothing.
func ValidatePosterFilter(value string) error {
	if namenorm.Lookup(value) == "" {
		return errPosterFilterEmpty()
	}
	return nil
}

// errPosterFilterEmpty builds the fixed empty-value validation error.
func errPosterFilterEmpty() error {
	return &PosterValidationError{
		Param:  PosterParamPoster,
		Reason: posterFilterEmptyReason,
		Err:    ErrPosterFilterEmpty,
	}
}

// ResolvePosterFilter resolves a query poster filter value to the
// complete list of matching posters, ordered by poster ID ascending
// (bytewise). A value equal to an existing poster ID resolves to that
// poster alone, with a nil MatchedName, even when another poster holds a
// name equal to the value. Any other value resolves in exact mode over
// every accrued name of every poster. No match is an empty, non-nil list
// and no error; a value empty after normalization is the
// ValidatePosterFilter error, raised before any read.
//
// It reads poster records only and takes no caller or visibility input,
// so the result is the same for every caller (SR-8.3).
func ResolvePosterFilter(ctx context.Context, s *store.Store, value string) ([]MatchedPoster, error) {
	if err := ValidatePosterFilter(value); err != nil {
		return nil, err
	}
	p, err := s.GetPoster(ctx, value)
	switch {
	case err == nil:
		return []MatchedPoster{{PosterID: p.ID, CurrentName: optionalName(p.CurrentName)}}, nil
	case !errors.Is(err, store.ErrNotFound):
		return nil, fmt.Errorf("core.ResolvePosterFilter: %w", err)
	}

	cands, err := rankPosterNames(ctx, s, value, namenorm.Lookup(value), true)
	if err != nil {
		// ErrEmptyQuery is unreachable: ValidatePosterFilter applied the
		// matcher's normalization above.
		return nil, fmt.Errorf("core.ResolvePosterFilter: %w", err)
	}
	out := make([]MatchedPoster, 0, len(cands))
	for _, c := range cands {
		name := c.MatchedName
		out = append(out, MatchedPoster{
			PosterID:    c.PosterID,
			MatchedName: &name,
			CurrentName: optionalName(c.CurrentName),
		})
	}
	// Exact-mode candidates all score the same, so the matcher already
	// orders them by poster ID; sorting here keeps the SR-9.1 order a
	// property of this function rather than of the matcher's tie order.
	sort.Slice(out, func(i, j int) bool { return out[i].PosterID < out[j].PosterID })
	return out, nil
}

// optionalName maps a stored name to its wire form: nil when unknown
// (empty), a pointer to a copy otherwise.
func optionalName(name string) *string {
	if name == "" {
		return nil
	}
	return &name
}

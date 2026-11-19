package core

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/coretype"
)

const queryPageLimit = 20_000

// EncodeQueryPage is the shared CLI JSON and MCP TextContent encoding.
// The final newline is part of the rendered-page character budget.
func EncodeQueryPage(page *Page) ([]byte, error) {
	buf, err := json.MarshalIndent(page, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(buf, '\n'), nil
}

func queryPageFits(page *Page) (bool, error) {
	buf, err := EncodeQueryPage(page)
	if err != nil {
		return false, fmt.Errorf("core.QueryPage: encode page: %w", err)
	}
	return utf8.RuneCount(buf) <= queryPageLimit, nil
}

// queryPageSizer counts successive prefixes without re-encoding their earlier
// results. Fixed page metadata is rendered once; each result is rendered once
// at its actual nesting depth. Only flags and the actual cursor vary by prefix.
// The caller must keep the fixed metadata unchanged while adding results.
type queryPageSizer struct {
	characters int
	results    int
}

func newQueryPageSizer(base *Page) (*queryPageSizer, error) {
	empty := *base
	empty.Results = []coretype.Envelope{}
	empty.HasMore = false
	empty.MoreBeyondBudget = false
	empty.NextCursor = nil
	buf, err := EncodeQueryPage(&empty)
	if err != nil {
		return nil, fmt.Errorf("core.QueryPage: encode page: %w", err)
	}
	return &queryPageSizer{characters: utf8.RuneCount(buf)}, nil
}

func (s *queryPageSizer) add(env *coretype.Envelope) error {
	// Array entries start four spaces in. MarshalIndent adds the prefix to
	// every line except the first, whose four spaces we count separately.
	buf, err := json.MarshalIndent(env, "    ", "  ")
	if err != nil {
		return fmt.Errorf("core.QueryPage: encode page: %w", err)
	}
	if s.results == 0 {
		// The original [] gains a newline after [, plus newline + two
		// spaces before ]. The brackets themselves were counted already.
		s.characters += len("\n\n  ")
	} else {
		s.characters += len(",\n")
	}
	s.characters += len("    ") + utf8.RuneCount(buf)
	s.results++
	return nil
}

func (s *queryPageSizer) size(page *Page) (int, error) {
	n := s.characters
	// The base rendered both flags as false; true is one character shorter.
	if page.HasMore {
		n--
	}
	if page.MoreBeyondBudget {
		n--
	}
	if page.NextCursor != nil {
		buf, err := json.Marshal(page.NextCursor)
		if err != nil {
			return 0, fmt.Errorf("core.QueryPage: encode page: %w", err)
		}
		n += len(",\n  \"cursor\": ") + utf8.RuneCount(buf)
	}
	return n, nil
}

func fitFirstQueryResult(page *Page) error {
	original := page.Results[0]
	setExcerpt(&page.Results[0], "")
	fits, err := queryPageFits(page)
	if err != nil {
		return err
	}
	if !fits {
		// The metadata-only cap exception covers required page fields as
		// well as result metadata. Retain it all, including the references
		// and cursor, and deliver this result with empty text.
		return nil
	}
	lo, hi := 0, utf8.RuneCountInString(original.Text)
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		page.Results[0] = original
		setExcerpt(&page.Results[0], boundedBody(original.Text, mid, nil))
		fits, err := queryPageFits(page)
		if err != nil {
			return err
		}
		if fits {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	page.Results[0] = original
	setExcerpt(&page.Results[0], boundedBody(original.Text, lo, nil))
	return nil
}

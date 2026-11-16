package core

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"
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

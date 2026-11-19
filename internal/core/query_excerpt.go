package core

// Query presentation bounds are independent of retrieval and stored text.
// Chunk excerpts use the bodies from the construction snapshot, since the
// newline-joined chunk text cannot be split back into messages safely.

import (
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/coretype"
)

const queryTextLimit = 2_000

// QuerySizeDescription is shared verbatim by CLI help and the MCP tool.
const QuerySizeDescription = "Results are bounded excerpts: text contains at most 2,000 Unicode characters; shortened text carries text_truncated: true and text_full_length (the original character count). When text_truncated: true omits needed text, use recall fetch (MCP recall_fetch) with the item_id values from the result's constituents, or matched_constituents for matching messages only. Pages contain at most k results and 20,000 rendered Unicode characters, including the cursor; a page whose required metadata alone exceeds the cap is returned whole, with result text emptied as needed. Follow the returned cursor while has_more is true; max_total counts results across the chain. If a client saves an oversized result to a file, it is still a result to read, not a failed search."

// setExcerpt preserves the original length even when page fitting shortens
// an already excerpted result a second time.
func setExcerpt(env *coretype.Envelope, text string) {
	if env.Text == text {
		return
	}
	if !env.TextTruncated {
		env.TextFullLength = utf8.RuneCountInString(env.Text)
	}
	env.TextTruncated = true
	env.Text = text
}

// boundedBody prefers complete lines, then words, then a rune boundary.
// An anchor whose first match lies past the prefix window starts near that
// match instead. Markers are included in the limit; unchanged text is exact.
func boundedBody(text string, limit int, terms []string) string {
	if utf8.RuneCountInString(text) <= limit {
		return text
	}
	if limit <= 0 {
		return ""
	}
	if limit == 1 {
		return "…"
	}
	runes := []rune(text)
	start, matchEnd := 0, 0
	lower := strings.ToLower(text)
	first := -1
	for _, term := range terms {
		if i := strings.Index(lower, term); i >= 0 && (first < 0 || i < first) {
			first = i
			matchEnd = utf8.RuneCountInString(lower[:i+len(term)])
		}
	}
	budget := limit - 1 // trailing omission marker
	if matchEnd > budget && first >= 0 {
		start = utf8.RuneCountInString(lower[:first])
		if start > 0 {
			budget-- // leading omission marker
		}
	}
	end := min(start+budget, len(runes))
	// Do not end a complete line/word before the match we selected.
	minEnd := min(max(matchEnd, start+1), end)
	line, word := -1, -1
	for i := start; i < end; i++ {
		if i >= minEnd && unicode.IsSpace(runes[i]) {
			word = i
			if runes[i] == '\n' {
				line = i
			}
		}
	}
	if line >= 0 {
		end = line
	} else if word >= 0 {
		end = word
	}
	out := string(runes[start:end])
	if start > 0 {
		out = "…" + out
	}
	if end < len(runes) {
		out += "…"
	}
	return out
}

func chunkExcerpt(ch *coretype.Chunk, items map[int64]coretype.Item, req QueryRequest, mode coretype.RetrievalMode) string {
	if utf8.RuneCountInString(ch.ChunkText) <= queryTextLimit {
		return ch.ChunkText
	}
	terms := strings.Fields(strings.ToLower(req.Text))
	// Duplicate query words must not inflate an anchor's priority.
	terms = uniqueStrings(terms)
	type anchor struct{ index, matches int }
	var anchors []anchor
	if mode == coretype.RetrievalModeLexical || mode == coretype.RetrievalModeHybrid {
		matched := passingConstituents(lexicalMatchedConstituents(ch, items, terms), items, req.Filter)
		byID := make(map[int64]bool, len(matched))
		for _, c := range matched {
			byID[c.ItemID] = true
		}
		for i, id := range ch.ConstituentItemIDs {
			if !byID[id] {
				continue
			}
			n := 0
			lower := strings.ToLower(items[id].Text)
			for _, term := range terms {
				if strings.Contains(lower, term) {
					n++
				}
			}
			anchors = append(anchors, anchor{i, n})
		}
		sort.SliceStable(anchors, func(i, j int) bool { return anchors[i].matches > anchors[j].matches })
	}
	pieces := make(map[int]string)
	excerptLength := 0
	// Counting a tentative join includes context separators and omissions.
	// There are at most 2,000 displayed characters, independent of chunk size.
	add := func(index int, anchorTerms []string) bool {
		// Do not keep joining and sorting a long tail of empty bodies
		// after their separators have filled the excerpt.
		if excerptLength >= queryTextLimit {
			return false
		}
		if index < 0 || index >= len(ch.ConstituentItemIDs) {
			return true
		}
		if _, exists := pieces[index]; exists {
			return true
		}
		pieces[index] = ""
		available := queryTextLimit - utf8.RuneCountInString(joinExcerptPieces(pieces))
		body := items[ch.ConstituentItemIDs[index]].Text
		if available < 0 || (available <= 1 && body != "") {
			delete(pieces, index)
			return false
		}
		pieces[index] = boundedBody(body, available, anchorTerms)
		excerptLength = queryTextLimit - available + utf8.RuneCountInString(pieces[index])
		return true
	}
	if len(anchors) == 0 {
		for i := range ch.ConstituentItemIDs {
			if !add(i, nil) {
				break
			}
		}
	} else {
		for _, a := range anchors {
			if !add(a.index, terms) {
				break
			}
			add(a.index-1, nil)
			add(a.index+1, nil)
		}
	}
	return joinExcerptPieces(pieces)
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	return out
}

func joinExcerptPieces(pieces map[int]string) string {
	indices := make([]int, 0, len(pieces))
	for i := range pieces {
		indices = append(indices, i)
	}
	sort.Ints(indices)
	var b strings.Builder
	for n, i := range indices {
		if n > 0 {
			if i == indices[n-1]+1 {
				b.WriteString("\n")
			} else {
				b.WriteString("\n…\n")
			}
		}
		b.WriteString(pieces[i])
	}
	return b.String()
}

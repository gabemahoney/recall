package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/store"
)

type fetchAnswerKind uint8

const (
	fetchRecord fetchAnswerKind = iota
	fetchNotFound
	fetchChanged
)

// fetchAnswer is classified once in the read snapshot. Both the final-fit
// candidate and the in-order fill use it, without another read or comparison.
type fetchAnswer struct {
	id         int64
	kind       fetchAnswerKind
	message    FetchMessage
	position   int
	fullLength int
	digest     [sha256.Size]byte
}

func emptyFetchResponse() FetchResponse {
	return FetchResponse{
		Messages: []FetchMessage{}, NotFound: []int64{}, Changed: []int64{},
	}
}

func fetchResponse(ctx context.Context, s *store.Store, state FetchCursor, restriction store.ConversationRestriction) (*FetchResponse, error) {
	var answers []fetchAnswer
	final := emptyFetchResponse()
	finalFits := true
	err := s.ReadFetchSnapshot(ctx, state.IDs, restriction, func(ids []int64, items map[int64]store.FetchItem) (bool, error) {
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			item, visible := items[id]
			answer := classifyFetchAnswer(id, item, visible, len(answers) == 0, state)
			answers = append(answers, answer)
			final = appendFetchAnswer(final, answer)
			var err error
			finalFits, err = fetchResponseFits(&final)
			if err != nil {
				return false, err
			}
			if !finalFits {
				// Complete answers only increase this no-cursor encoding. Once
				// it is too large, neither final fit nor packing can use later
				// rows. Only the rest of this already-read batch is discarded.
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, fmt.Errorf("core.Fetch: read answers: %w", err)
	}
	if finalFits {
		return &final, nil
	}
	return packFetchAnswers(answers, state.IDs)
}

func classifyFetchAnswer(id int64, item store.FetchItem, visible, head bool, state FetchCursor) fetchAnswer {
	answer := fetchAnswer{id: id, kind: fetchNotFound}
	if !visible {
		return answer
	}
	answer.fullLength = utf8.RuneCountInString(item.Text)
	answer.digest = sha256.Sum256([]byte(item.Text))
	if head && state.Position > 0 {
		if !bytes.Equal(answer.digest[:], state.Digest) || answer.fullLength <= state.Position {
			answer.kind = fetchChanged
			return answer
		}
		answer.position = state.Position
	}
	answer.kind = fetchRecord
	answer.message = FetchMessage{
		ItemID: id, Source: item.Source, Scope: item.Scope, Timestamp: item.Timestamp,
		Author: item.Author, SourceRef: item.SourceRef,
		ConversationName: item.ConversationName, ConversationKind: item.ConversationKind,
		Text: item.Text[fetchByteOffset(item.Text, answer.position):],
	}
	if answer.position > 0 {
		position, length := answer.position, answer.fullLength
		answer.message.TextOffset, answer.message.TextFullLength = &position, &length
	}
	return answer
}

func appendFetchAnswer(response FetchResponse, answer fetchAnswer) FetchResponse {
	switch answer.kind {
	case fetchNotFound:
		response.NotFound = append(response.NotFound, answer.id)
	case fetchChanged:
		response.Changed = append(response.Changed, answer.id)
	case fetchRecord:
		response.Messages = append(response.Messages, answer.message)
	}
	return response
}

func fetchResponseFits(response *FetchResponse) (bool, error) {
	encoded, err := EncodeFetchResponse(response)
	if err != nil {
		return false, fmt.Errorf("core.Fetch: encode response: %w", err)
	}
	return utf8.RuneCount(encoded) <= queryPageLimit, nil
}

// setFetchContinuation always takes the full pending queue, including unread
// IDs. Finishing an answer resets Position and Digest; a partial head keeps
// both. No state survives outside the response's cursor.
func setFetchContinuation(response *FetchResponse, next FetchCursor) error {
	response.HasMore = len(next.IDs) > 0
	response.NextCursor = nil
	if response.HasMore {
		token, err := EncodeFetchCursor(&next)
		if err != nil {
			return fmt.Errorf("core.Fetch: encode cursor: %w", err)
		}
		response.NextCursor = &token
	}
	return nil
}

func packFetchAnswers(answers []fetchAnswer, pending []int64) (*FetchResponse, error) {
	response := emptyFetchResponse()
	for i, answer := range answers {
		whole := appendFetchAnswer(response, answer)
		if err := setFetchContinuation(&whole, FetchCursor{IDs: pending[i+1:]}); err != nil {
			return nil, err
		}
		fits, err := fetchResponseFits(&whole)
		if err != nil {
			return nil, err
		}
		if fits {
			response = whole
			continue
		}
		if answer.kind != fetchRecord || answer.message.Text == "" {
			if i == 0 {
				// A first terminal answer or empty whole message always makes
				// progress, even when its required metadata exceeds the bound.
				return &whole, nil
			}
			return &response, nil
		}

		length, err := longestFetchPiece(response, answer, pending[i:])
		if err != nil {
			return nil, err
		}
		if length == 0 {
			if i > 0 {
				return &response, nil
			}
			// Metadata is never clipped. One code point is the only text
			// exception, even when its JSON escape is all that exceeds the
			// bound. An empty piece would not advance the chain.
			length = 1
		}
		piece, err := fetchPieceResponse(response, answer, pending[i:], length)
		if err != nil {
			return nil, err
		}
		return &piece, nil // a split record always ends this response
	}
	return &response, nil
}

func longestFetchPiece(response FetchResponse, answer fetchAnswer, pending []int64) (int, error) {
	// The full remainder was tested separately: completing it can drop the
	// cursor or change its ID stream. For strictly partial pieces the queue
	// and digest stay fixed, and text and Position costs only grow, so binary
	// search is monotone. A fitting piece cannot itself exceed the page bound.
	lo, hi := 0, min(answer.fullLength-answer.position-1, queryPageLimit)
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		trial, err := fetchPieceResponse(response, answer, pending, mid)
		if err != nil {
			return 0, err
		}
		fits, err := fetchResponseFits(&trial)
		if err != nil {
			return 0, err
		}
		if fits {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo, nil
}

func fetchPieceResponse(response FetchResponse, answer fetchAnswer, pending []int64, length int) (FetchResponse, error) {
	message := answer.message
	message.Text = message.Text[:fetchByteOffset(message.Text, length)]
	position, fullLength := answer.position, answer.fullLength
	message.TextOffset, message.TextFullLength = &position, &fullLength
	response.Messages = append(response.Messages, message)
	next := FetchCursor{IDs: pending[1:]}
	if end := position + length; end < fullLength {
		next = FetchCursor{IDs: pending, Position: end, Digest: answer.digest[:]}
	}
	if err := setFetchContinuation(&response, next); err != nil {
		return FetchResponse{}, err
	}
	return response, nil
}

// fetchByteOffset finds a rune boundary without allocating a rune slice of a
// potentially huge stored message. A whole-body offset is its byte length.
func fetchByteOffset(text string, position int) int {
	n := 0
	for offset := range text {
		if n == position {
			return offset
		}
		n++
	}
	return len(text)
}

package config

// Counting a secrets file's values in other bytes, for the operator's
// secrets-exposure check (`recall secrets check-exposure`).
//
// SecretsFile.Matcher builds a SecretMatcher from every non-empty value
// in the file, whatever its key and whatever the admin secret's
// strength state. The matcher only ever answers how many times its
// values occur in the bytes it is given; it has no way to return,
// print or compare out a value, and every rendering of it is
// SecretPlaceholder. The values stay inside this package.
//
// # What counts as a match
//
// Each value is searched for as its raw bytes and, when it differs, as
// its JSON string encodings, with and without HTML escaping, without
// the surrounding quotes (the forms a value takes inside a JSON document
// such as an invocation-log argv, Topic parameters or status JSON).
// The URL-safe admin secret and the usual token shapes
// encode identically, so for them only the raw form is searched. No
// other encoding (base64, URL escaping, hex) is searched.
//
// Matches of one form are counted without overlap, left to right. The
// count is the sum over every form of every value, so a value that is
// a substring of another value is counted inside it too: a count is
// "how many places hold a secret's bytes", never fewer than the truth.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
)

// SecretMatcher counts occurrences of a secrets file's values. The zero
// value and a nil matcher have no values and count nothing. Safe for
// concurrent use: nothing is written after construction.
type SecretMatcher struct {
	// patterns are the forms searched for (see the file comment), each
	// non-empty and distinct. Unexported, and never rendered.
	patterns [][]byte

	// maxLen is the longest pattern's length.
	maxLen int

	// values is how many distinct non-empty values the matcher holds.
	values int
}

// Matcher returns a matcher over every non-empty value in the file. A
// nil file gives a matcher with no values.
func (f *SecretsFile) Matcher() *SecretMatcher {
	m := &SecretMatcher{}
	if f == nil {
		return m
	}
	keys := make([]string, 0, len(f.values))
	for k := range f.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	seenValue := map[string]bool{}
	seenPattern := map[string]bool{}
	add := func(p []byte) {
		if len(p) == 0 || seenPattern[string(p)] {
			return
		}
		seenPattern[string(p)] = true
		m.patterns = append(m.patterns, p)
		if len(p) > m.maxLen {
			m.maxLen = len(p)
		}
	}
	for _, k := range keys {
		v := f.values[k].value()
		if v == "" || seenValue[v] {
			continue
		}
		seenValue[v] = true
		m.values++
		add([]byte(v))
		add(jsonStringBody(v, true))
		add(jsonStringBody(v, false))
	}
	return m
}

// jsonStringBody returns v's JSON string encoding without the quotes,
// using the requested HTML escaping mode.
func jsonStringBody(v string, escapeHTML bool) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(escapeHTML)
	if err := enc.Encode(v); err != nil {
		// A string always encodes to a bytes.Buffer; nothing to add otherwise.
		return nil
	}
	b := buf.Bytes()
	return b[1 : len(b)-2] // Strip the quotes and Encode's trailing newline.
}

// Values returns how many distinct non-empty values the matcher holds.
func (m *SecretMatcher) Values() int {
	if m == nil {
		return 0
	}
	return m.values
}

// Count returns how many matches data holds (see the file comment).
func (m *SecretMatcher) Count(data []byte) int {
	if m == nil {
		return 0
	}
	n := 0
	for _, p := range m.patterns {
		n += bytes.Count(data, p)
	}
	return n
}

// countReaderChunk is how much CountReader reads at a time.
const countReaderChunk = 256 << 10

// CountReader returns how many matches the bytes read from r hold,
// holding at most one chunk plus the longest pattern in memory. The
// count equals Count over all the bytes at once for every value that
// cannot overlap itself (any random secret). A read error ends the
// count and is returned with the count so far.
func (m *SecretMatcher) CountReader(r io.Reader) (int, error) {
	if m == nil || len(m.patterns) == 0 {
		_, err := io.Copy(io.Discard, r)
		return 0, err
	}
	keep := m.maxLen - 1
	buf := make([]byte, 0, keep+countReaderChunk)
	carry := 0 // bytes at the start of buf already searched last round
	n := 0
	for {
		chunk := buf[len(buf):cap(buf)]
		read, err := r.Read(chunk)
		buf = buf[:len(buf)+read]
		if read > 0 {
			n += m.countBeyond(buf, carry)
			// Keep the last keep bytes: a match can start in them and end
			// in the next chunk. A match lying wholly inside them was
			// counted already, and countBeyond skips it next round.
			if tail := len(buf) - keep; tail > 0 {
				copy(buf, buf[tail:])
				buf = buf[:keep]
			}
			carry = len(buf)
		}
		if errors.Is(err, io.EOF) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
	}
}

// countBeyond counts the matches in window that end after its first
// searched bytes, which the previous round already counted.
func (m *SecretMatcher) countBeyond(window []byte, searched int) int {
	n := 0
	for _, p := range m.patterns {
		for i := 0; ; {
			j := bytes.Index(window[i:], p)
			if j < 0 {
				break
			}
			end := i + j + len(p)
			if end > searched {
				n++
			}
			i = end
		}
	}
	return n
}

// String returns SecretPlaceholder. The rendering methods have value
// receivers so a matcher printed by value or by pointer never shows a
// pattern.
func (m SecretMatcher) String() string { return SecretPlaceholder }

// GoString returns SecretPlaceholder, so %#v never shows a value.
func (m SecretMatcher) GoString() string { return SecretPlaceholder }

// Format writes SecretPlaceholder for every verb and flag.
func (m SecretMatcher) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, SecretPlaceholder)
}

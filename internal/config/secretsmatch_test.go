package config_test

// Tests: SecretsFile.Matcher and SecretMatcher (secretsmatch.go), the
// count-only matcher behind `recall secrets check-exposure`, at the unit
// level.
//
// Every value is a run-time testkit secret, or derived from one with
// testkit.SecretWithAt, written to a test-owned file with
// writeSecretsLines (secrets_test.go) and loaded with LoadSecretsFile.
// No value is printed; failures show counts only.
//
// Covered here:
//   - which values are matched: every non-empty value of every key, a
//     value shared by two keys once, empty values never;
//   - forms: the raw bytes, plus the JSON string form when it differs
//     (a quote, a backslash, '<'), and nothing else (no base64, URL or
//     hex form); a value inside another value counts in both;
//   - CountReader agrees with Count across its read-chunk boundary,
//     including a match that straddles it, and returns the count so far
//     with a read error;
//   - a nil matcher counts nothing, and no rendering of a matcher shows
//     a value.
//
// Not here: the exposure check's locations (internal/exposure) and the
// file's load checks (secrets_test.go).

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// matcherOf loads a secrets file of lines and returns its matcher.
func matcherOf(t *testing.T, lines ...string) *config.SecretMatcher {
	t.Helper()
	path := writeSecretsLines(t, "\n", append([]string{secretsTestHeader}, lines...)...)
	f, err := config.LoadSecretsFile(path, config.SecretsLoadOptions{})
	if err != nil || f == nil {
		t.Fatalf("load secrets file: loaded %v, err %v", f != nil, err)
	}
	return f.Matcher()
}

// entry is one KEY=value line.
func entry(key string, s testkit.TestSecret) string { return key + "=" + s.Reveal() }

// jsonBody is s's JSON string form without the quotes.
func jsonBody(t *testing.T, s testkit.TestSecret) string {
	t.Helper()
	b, err := json.Marshal(s.Reveal())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b[1 : len(b)-1])
}

// TestSecretMatcher_Values: which values the matcher holds.
func TestSecretMatcher_Values(t *testing.T) {
	a, b := testkit.NewAdminSecret(t), testkit.NewAdminSecret(t)
	cases := []struct {
		name  string
		lines []string
		want  int
	}{
		{"admin only", []string{entry(config.AdminSecretKey, a)}, 1},
		{"every key", []string{entry(config.AdminSecretKey, a), entry(testkit.SecretsUnusedKey, b)}, 2},
		{"a value shared by two keys", []string{entry(config.AdminSecretKey, a), entry(testkit.SecretsUnusedKey, a)}, 1},
		{"empty values", []string{config.AdminSecretKey + "=", testkit.SecretsUnusedKey + "="}, 0},
		{"no entries", nil, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := matcherOf(t, tc.lines...).Values(); got != tc.want {
				t.Fatalf("Values() = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestSecretMatcher_Count: the forms counted (see the file comment).
func TestSecretMatcher_Count(t *testing.T) {
	admin := testkit.NewAdminSecret(t)
	other := testkit.NewAdminSecret(t)
	quoted := testkit.SecretWithAt(t, testkit.NewAdminSecret(t), 5, `"`)
	backslash := testkit.SecretWithAt(t, testkit.NewAdminSecret(t), 7, `\`)
	angle := testkit.SecretWithAt(t, testkit.NewAdminSecret(t), 9, "<")
	// inner is a prefix of outer's value: a separate secret in its own
	// right.
	outer := testkit.NewAdminSecret(t)
	inner := testkit.NewAdminSecretOfLength(t, 1)
	inner = testkit.SecretWithAt(t, inner, 0, outer.Reveal()[:20])

	cases := []struct {
		name  string
		lines []string
		data  func(t *testing.T) string
		want  int
	}{
		{
			name:  "raw value, every occurrence",
			lines: []string{entry(config.AdminSecretKey, admin)},
			data:  func(*testing.T) string { return "a " + admin.Reveal() + " b " + admin.Reveal() + admin.Reveal() },
			want:  3,
		},
		{
			name:  "a value of a key recall does not use",
			lines: []string{entry(config.AdminSecretKey, admin), entry(testkit.SecretsUnusedKey, other)},
			data:  func(*testing.T) string { return other.Reveal() + "\n" + admin.Reveal() },
			want:  2,
		},
		{
			name:  "a URL-safe value has one form",
			lines: []string{entry(config.AdminSecretKey, admin)},
			data:  func(t *testing.T) string { return jsonBody(t, admin) },
			want:  1,
		},
		{
			name:  "quote: raw and JSON forms",
			lines: []string{entry(config.AdminSecretKey, quoted)},
			data: func(t *testing.T) string {
				doc, _ := json.Marshal(map[string]string{"v": quoted.Reveal()})
				return quoted.Reveal() + "\n" + string(doc)
			},
			want: 2,
		},
		{
			name:  "backslash: JSON form",
			lines: []string{entry(config.AdminSecretKey, backslash)},
			data:  func(t *testing.T) string { return jsonBody(t, backslash) },
			want:  1,
		},
		{
			name:  "angle bracket: JSON form escapes it",
			lines: []string{entry(config.AdminSecretKey, angle)},
			data:  func(t *testing.T) string { return jsonBody(t, angle) + " " + angle.Reveal() },
			want:  2,
		},
		{
			name:  "other encodings are not searched",
			lines: []string{entry(config.AdminSecretKey, quoted)},
			data: func(*testing.T) string {
				v := []byte(quoted.Reveal())
				return base64.StdEncoding.EncodeToString(v) + " " + url.QueryEscape(quoted.Reveal()) + " " + hex.EncodeToString(v)
			},
			want: 0,
		},
		{
			name:  "a value inside another counts in both",
			lines: []string{entry(config.AdminSecretKey, outer), entry(testkit.SecretsUnusedKey, inner)},
			data:  func(*testing.T) string { return outer.Reveal() },
			want:  2,
		},
		{
			name:  "no value present",
			lines: []string{entry(config.AdminSecretKey, admin)},
			data:  func(*testing.T) string { return strings.Repeat("recall ", 100) + other.Reveal() },
			want:  0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := matcherOf(t, tc.lines...)
			data := []byte(tc.data(t))
			if got := m.Count(data); got != tc.want {
				t.Errorf("Count = %d, want %d", got, tc.want)
			}
			got, err := m.CountReader(bytes.NewReader(data))
			if err != nil || got != tc.want {
				t.Errorf("CountReader = %d, %v; want %d, nil", got, err, tc.want)
			}
		})
	}
}

// countReaderChunk mirrors the matcher's read size (256 KiB): data
// longer than it makes CountReader carry a tail between reads.
const countReaderChunk = 256 << 10

// shortReader returns at most n bytes per Read, so reads end at
// arbitrary offsets.
type shortReader struct {
	r io.Reader
	n int
}

func (o shortReader) Read(p []byte) (int, error) {
	if len(p) > o.n {
		p = p[:o.n]
	}
	return o.r.Read(p)
}

// failingReader returns data, then err.
type failingReader struct {
	data []byte
	err  error
}

func (f *failingReader) Read(p []byte) (int, error) {
	if len(f.data) == 0 {
		return 0, f.err
	}
	n := copy(p, f.data)
	f.data = f.data[n:]
	return n, nil
}

// TestSecretMatcher_CountReaderAcrossChunks: CountReader equals Count
// when matches straddle a read boundary, at the chunk size and with
// short reads.
func TestSecretMatcher_CountReaderAcrossChunks(t *testing.T) {
	s := testkit.NewAdminSecret(t)
	quoted := testkit.SecretWithAt(t, testkit.NewAdminSecret(t), 3, `"`)
	m := matcherOf(t, entry(config.AdminSecretKey, s), entry(testkit.SecretsUnusedKey, quoted))
	v := s.Reveal()

	var b bytes.Buffer
	// One match straddling the first chunk boundary, one ending exactly
	// on the second, one starting exactly on the third, the JSON form of
	// the other value straddling the fourth.
	pad := func(to int) {
		for b.Len() < to {
			b.WriteByte('.')
		}
	}
	pad(countReaderChunk - len(v)/2)
	b.WriteString(v)
	pad(2*countReaderChunk - len(v))
	b.WriteString(v)
	pad(3 * countReaderChunk)
	b.WriteString(v)
	q := jsonBody(t, quoted)
	pad(4*countReaderChunk - 2)
	b.WriteString(q)
	b.WriteString(strings.Repeat(".", 100))
	data := b.Bytes()

	const want = 4
	if got := m.Count(data); got != want {
		t.Fatalf("Count = %d, want %d", got, want)
	}
	readers := map[string]func() io.Reader{
		"whole reads":  func() io.Reader { return bytes.NewReader(data) },
		"7-byte reads": func() io.Reader { return shortReader{r: bytes.NewReader(data), n: 7} },
		"1-byte reads": func() io.Reader { return shortReader{r: bytes.NewReader(data), n: 1} },
	}
	for name, r := range readers {
		t.Run(name, func(t *testing.T) {
			got, err := m.CountReader(r())
			if err != nil || got != want {
				t.Fatalf("CountReader = %d, %v; want %d, nil", got, err, want)
			}
		})
	}
	t.Run("read error", func(t *testing.T) {
		boom := errors.New("read failed")
		got, err := m.CountReader(&failingReader{data: []byte(v + "." + v), err: boom})
		if !errors.Is(err, boom) || got != 2 {
			t.Fatalf("CountReader = %d, %v; want 2 and the read error", got, err)
		}
	})
}

// TestSecretMatcher_NilAndRendering: a nil matcher counts nothing, and
// no rendering of a loaded matcher shows a value.
func TestSecretMatcher_NilAndRendering(t *testing.T) {
	var nilM *config.SecretMatcher
	if nilM.Values() != 0 || nilM.Count([]byte("x")) != 0 {
		t.Fatalf("nil matcher: Values %d, Count %d; want 0, 0", nilM.Values(), nilM.Count([]byte("x")))
	}
	if n, err := nilM.CountReader(strings.NewReader("data")); n != 0 || err != nil {
		t.Fatalf("nil matcher CountReader = %d, %v; want 0, nil", n, err)
	}

	s := testkit.NewAdminSecret(t)
	quoted := testkit.SecretWithAt(t, testkit.NewAdminSecret(t), 3, `"`)
	m := matcherOf(t, entry(config.AdminSecretKey, s), entry(testkit.SecretsUnusedKey, quoted))
	holder := struct{ M *config.SecretMatcher }{m}
	var out strings.Builder
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
		fmt.Fprintf(&out, verb+"\n", m)
		fmt.Fprintf(&out, verb+"\n", *m)
	}
	fmt.Fprintf(&out, "%+v\n%#v\n", holder, holder)
	fmt.Fprint(&out, m.String(), m.GoString())
	testkit.AssertNoSecrets(t, "matcher renderings", []byte(out.String()), s, quoted)
	if n := m.Count([]byte(out.String())); n != 0 {
		t.Errorf("matcher renderings hold %d matches of its own values", n)
	}
	if !strings.Contains(out.String(), config.SecretPlaceholder) {
		t.Errorf("matcher renderings do not show %q", config.SecretPlaceholder)
	}
}

package core

// CallerDeclaration rendering tests (t3.4oh.ue.88.tx; SR-11.4, SR-15.2).
// In-package so the test can confirm a declaration really carries its
// value (Declared and *claim) before asserting that no rendering shows
// it. The declared value is generated at run time (crypto/rand) and is
// never printed. Cover:
//   - every standard fmt verb (%v %+v %#v %s %q %x %X %d) of the value,
//     a pointer to it, an exported and an unexported struct field, an
//     exported and an unexported *CallerDeclaration field, a slice
//     element, a map value and a map key: the raw value and its hex
//     forms never appear, and CallerPlaceholder appears wherever fmt can
//     call the methods (everything except the unexported fields, which
//     fmt walks by reflection and prints as an address or <nil>);
//   - slog's text and JSON handlers, on the declaration, a pointer and an
//     enclosing struct;
//   - json.Marshal (including as a map key) and MarshalText, which always
//     give the placeholder;
//   - Declared for the zero value, DeclareCaller("") and a value.
//
// Not here: the declaration's path through the surfaces into core and
// cursor byte-identity (the surface and cursor tests).

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// randomCallerValue returns a fresh run-time value to declare.
func randomCallerValue(t *testing.T) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return hex.EncodeToString(b)
}

// assertNoCallerValue fails if out contains raw or its lower- or
// upper-case hex encoding (the %x and %X forms of the string), and
// reports whether out is clean. Quoted forms contain raw, so the raw
// check covers them. The failure message names the rendering, never the
// value; callers print out only when it is clean.
func assertNoCallerValue(t *testing.T, label, out, raw string) bool {
	t.Helper()
	hexRaw := hex.EncodeToString([]byte(raw))
	for _, form := range []string{raw, hexRaw, strings.ToUpper(hexRaw)} {
		if strings.Contains(out, form) {
			t.Errorf("%s: rendering contains the declared value", label)
			return false
		}
	}
	return true
}

// callerDeclarations returns the three declaration shapes: zero, empty
// and a run-time value. Every rendering must be the same for all three.
func callerDeclarations(raw string) []struct {
	name string
	d    CallerDeclaration
} {
	return []struct {
		name string
		d    CallerDeclaration
	}{
		{"zero", CallerDeclaration{}},
		{"empty", DeclareCaller("")},
		{"declared", DeclareCaller(raw)},
	}
}

func TestCallerDeclaration_Declared(t *testing.T) {
	raw := randomCallerValue(t)
	for _, c := range callerDeclarations(raw) {
		want := c.name == "declared"
		if got := c.d.Declared(); got != want {
			t.Errorf("%s: Declared() = %v, want %v", c.name, got, want)
		}
	}
	d := DeclareCaller(raw)
	if d.claim == nil || *d.claim != raw {
		t.Fatal("DeclareCaller did not carry the declared value")
	}
	if DeclareCaller("").claim != nil {
		t.Error(`DeclareCaller("") holds a claim, want nil`)
	}
}

func TestCallerDeclaration_FmtNeverShowsValue(t *testing.T) {
	raw := randomCallerValue(t)
	verbs := []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d"}
	for _, c := range callerDeclarations(raw) {
		d := c.d
		subjects := []struct {
			name            string
			arg             any
			wantPlaceholder bool
		}{
			{"value", d, true},
			{"pointer", &d, true},
			{"exported field", struct{ Caller CallerDeclaration }{d}, true},
			{"exported pointer field", struct{ Caller *CallerDeclaration }{&d}, true},
			{"unexported field", struct{ caller CallerDeclaration }{d}, false},
			{"unexported pointer field", struct{ caller *CallerDeclaration }{&d}, false},
			{"slice element", []CallerDeclaration{d}, true},
			{"map value", map[string]CallerDeclaration{"k": d}, true},
			{"map key", map[CallerDeclaration]int{d: 1}, true},
		}
		for _, s := range subjects {
			for _, verb := range verbs {
				label := fmt.Sprintf("%s declaration, %s, %s", c.name, s.name, verb)
				out := fmt.Sprintf(verb, s.arg)
				clean := assertNoCallerValue(t, label, out, raw)
				if clean && s.wantPlaceholder && !strings.Contains(out, CallerPlaceholder) {
					t.Errorf("%s: got %q, want it to contain %q", label, out, CallerPlaceholder)
				}
			}
		}
	}
}

func TestCallerDeclaration_SlogNeverShowsValue(t *testing.T) {
	raw := randomCallerValue(t)
	d := DeclareCaller(raw)
	handlers := []struct {
		name string
		new  func(*bytes.Buffer) slog.Handler
	}{
		{"text", func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) }},
		{"json", func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) }},
	}
	for _, h := range handlers {
		var buf bytes.Buffer
		slog.New(h.new(&buf)).Info("request",
			"caller", d,
			"caller_ptr", &d,
			"request", struct {
				Caller CallerDeclaration
				caller CallerDeclaration
			}{d, d},
		)
		out := buf.String()
		clean := assertNoCallerValue(t, h.name+" handler", out, raw)
		if clean && !strings.Contains(out, CallerPlaceholder) {
			t.Errorf("%s handler: got %q, want it to contain %q", h.name, out, CallerPlaceholder)
		}
	}
}

func TestCallerDeclaration_MarshalAlwaysPlaceholder(t *testing.T) {
	raw := randomCallerValue(t)
	quoted, err := json.Marshal(CallerPlaceholder)
	if err != nil {
		t.Fatal(err)
	}
	q := string(quoted)
	for _, c := range callerDeclarations(raw) {
		d := c.d
		cases := []struct {
			name string
			v    any
			want string
		}{
			{"value", d, q},
			{"pointer", &d, q},
			{"exported field", struct{ Caller CallerDeclaration }{d}, `{"Caller":` + q + `}`},
			{"exported pointer field", struct{ Caller *CallerDeclaration }{&d}, `{"Caller":` + q + `}`},
			{"slice element", []CallerDeclaration{d}, `[` + q + `]`},
			{"map value", map[string]CallerDeclaration{"k": d}, `{"k":` + q + `}`},
			{"map key", map[CallerDeclaration]int{d: 1}, `{` + q + `:1}`},
		}
		for _, tc := range cases {
			label := c.name + " declaration, " + tc.name
			b, err := json.Marshal(tc.v)
			if err != nil {
				t.Errorf("%s: json.Marshal: %v", label, err)
				continue
			}
			clean := assertNoCallerValue(t, label, string(b), raw)
			if clean && string(b) != tc.want {
				t.Errorf("%s: json.Marshal = %s, want %s", label, b, tc.want)
			}
		}
		text, err := d.MarshalText()
		if err != nil {
			t.Errorf("%s declaration: MarshalText: %v", c.name, err)
		} else if assertNoCallerValue(t, c.name+" declaration, MarshalText", string(text), raw) &&
			string(text) != CallerPlaceholder {
			t.Errorf("%s declaration: MarshalText = %q, want %q", c.name, text, CallerPlaceholder)
		}
	}
}

package harness

// Capture parser: turns a designated `recall query ...` invocation —
// recorded AS THE AGENT AUTHORED IT, one verbatim command-line string
// per query ID (SR-1.5) — into the existing Plan struct with three
// programmatically distinguishable outcomes:
//
//   - CaptureOK: a Plan, ready to feed Executor.Run.
//   - CaptureUnmappedFlag: one of the four unmapped-by-design flags
//     (--filter, --source, --max-total, --cursor) appeared; the
//     grading path scores this "F by design" (SR-4.3). --half-life-days
//     left this set on 2026-09-20 (b.b81 follow-up): it is a retrieval-
//     strategy knob the planner is now legitimately steered toward,
//     unlike the remaining four, which are pagination/source plumbing.
//   - CaptureParseError: unparseable argv, unknown flag, missing flag
//     value, a stray --state-dir, a second positional, non-integer --k,
//     unsupported shell syntax, or a non-`recall query` command
//     (SR-4.4).
//
// Nothing is ever executed or shelled out — the tokenizer is a pure,
// hand-rolled POSIX subset (SR-11.2: no new dependencies). The input
// string is never modified or normalized; the batch seam persists it
// verbatim as raw_invocation (SR-9.3).

import (
	"fmt"
	"strconv"
	"strings"
)

// CaptureClass is the classification of a ParseInvocation result.
type CaptureClass int

const (
	// CaptureOK: the argv parsed cleanly and Plan is populated.
	CaptureOK CaptureClass = iota
	// CaptureUnmappedFlag: one of the SR-4.3 unmapped-by-design flags
	// was present. Grading path scores F by design.
	CaptureUnmappedFlag
	// CaptureParseError: the string / argv could not be mapped to a
	// Plan. Grading path scores F for the question, never aborts.
	CaptureParseError
)

// CaptureResult carries the outcome of parsing one designated
// invocation. Exactly one of Plan / Err is meaningful depending on
// Class; UnmappedFlag names the offending flag when Class ==
// CaptureUnmappedFlag.
type CaptureResult struct {
	Class        CaptureClass
	Plan         Plan
	UnmappedFlag string
	Err          string
}

// unmappedByDesign is the SR-4.3 set: these flags belong to the CLI
// but the harness intentionally does not project them onto Plan, so
// the grading path can distinguish "agent used a real recall flag we
// don't score" from "agent typed garbage".
var unmappedByDesign = map[string]struct{}{
	"--filter":    {},
	"--source":    {},
	"--max-total": {},
	"--cursor":    {},
}

// ParseInvocation is the pinned seam contract consumed by the batch
// seam Epic (t1.ou8.1a): one verbatim command-line string in, one
// classified CaptureResult out. Callers must not tokenize.
func ParseInvocation(cmdline string) CaptureResult {
	argv, err := tokenize(cmdline)
	if err != nil {
		return CaptureResult{Class: CaptureParseError, Err: "tokenize: " + err.Error()}
	}
	if len(argv) < 2 || argv[0] != "recall" || argv[1] != "query" {
		return CaptureResult{
			Class: CaptureParseError,
			Err:   "not a `recall query` invocation",
		}
	}
	return MapArgv(argv[2:])
}

// MapArgv turns the argv slice AFTER the leading `recall query`
// tokens into a CaptureResult. Exported for tests and for callers
// that already have an argv slice in hand.
//
// Rules (SR-4.1..SR-4.4):
//   - one positional  -> Plan.Text; a second positional is a parse error
//   - --mode VAL      -> Plan.Mode verbatim (no enum check)
//   - --scope VAL     -> Plan.Channel verbatim (IDs or names)
//   - --author VAL    -> Plan.Author verbatim (IDs or names)
//   - --after VAL     -> Plan.After verbatim
//   - --before VAL    -> Plan.Before verbatim
//   - --k VAL         -> Plan.K (must be integer; no range check)
//   - --half-life-days VAL -> Plan.HalfLifeDays verbatim (must parse
//     as a float; range checks are the CLI's job, mirroring --k)
//   - --intent VAL    -> Plan.Intent verbatim (free-form string, no
//     validation, mirroring --mode/--author)
//   - --json          -> silently stripped (never an error)
//   - --filter/--source/--max-total/--cursor
//     -> CaptureUnmappedFlag naming the flag
//   - both `--flag value` and `--flag=value` spellings parse
//   - any other flag (including --state-dir), missing value, or a
//     bare `-x` short option -> CaptureParseError
//   - absent --mode leaves Plan.Mode EMPTY (SR-4.2): the round-trip
//     through Executor.Args re-derives it.
func MapArgv(argv []string) CaptureResult {
	var plan Plan
	sawPositional := false

	for i := 0; i < len(argv); i++ {
		tok := argv[i]
		if tok == "" {
			return CaptureResult{Class: CaptureParseError, Err: "empty token"}
		}
		if !strings.HasPrefix(tok, "-") {
			if sawPositional {
				return CaptureResult{
					Class: CaptureParseError,
					Err:   fmt.Sprintf("second positional argument: %q", tok),
				}
			}
			plan.Text = tok
			sawPositional = true
			continue
		}

		// Flag. Split on the first '=' if present.
		flag := tok
		var value string
		haveValue := false
		if eq := strings.IndexByte(tok, '='); eq >= 0 {
			flag = tok[:eq]
			value = tok[eq+1:]
			haveValue = true
		}

		// Reject bare short options and `--` end-of-flags sentinel
		// alike: neither is part of the authored surface.
		if !strings.HasPrefix(flag, "--") || flag == "--" {
			return CaptureResult{
				Class: CaptureParseError,
				Err:   fmt.Sprintf("unsupported flag syntax: %q", tok),
			}
		}

		// --json is silently stripped and takes no value.
		if flag == "--json" {
			if haveValue {
				return CaptureResult{
					Class: CaptureParseError,
					Err:   "--json does not take a value",
				}
			}
			continue
		}

		// Unmapped-by-design: still consume the value if it's in a
		// following token, so we return the F-by-design classification
		// (not a parse error) naming this flag.
		if _, ok := unmappedByDesign[flag]; ok {
			if !haveValue {
				if i+1 >= len(argv) {
					return CaptureResult{
						Class: CaptureParseError,
						Err:   fmt.Sprintf("flag %s missing value", flag),
					}
				}
				i++
			}
			return CaptureResult{
				Class:        CaptureUnmappedFlag,
				UnmappedFlag: flag,
				Err:          fmt.Sprintf("unmapped-by-design flag: %s", flag),
			}
		}

		// Mapped flags. All require a value.
		switch flag {
		case "--mode", "--scope", "--author", "--after", "--before", "--k",
			"--half-life-days", "--intent":
			if !haveValue {
				if i+1 >= len(argv) {
					return CaptureResult{
						Class: CaptureParseError,
						Err:   fmt.Sprintf("flag %s missing value", flag),
					}
				}
				value = argv[i+1]
				i++
			}
			switch flag {
			case "--mode":
				plan.Mode = value
			case "--scope":
				plan.Channel = value
			case "--author":
				plan.Author = value
			case "--after":
				plan.After = value
			case "--before":
				plan.Before = value
			case "--k":
				n, err := strconv.Atoi(value)
				if err != nil {
					return CaptureResult{
						Class: CaptureParseError,
						Err:   fmt.Sprintf("--k value %q is not an integer", value),
					}
				}
				plan.K = n
			case "--half-life-days":
				if _, err := strconv.ParseFloat(value, 64); err != nil {
					return CaptureResult{
						Class: CaptureParseError,
						Err:   fmt.Sprintf("--half-life-days value %q is not a number", value),
					}
				}
				plan.HalfLifeDays = value
			case "--intent":
				plan.Intent = value
			}
		default:
			return CaptureResult{
				Class: CaptureParseError,
				Err:   fmt.Sprintf("unknown flag: %s", flag),
			}
		}
	}

	return CaptureResult{Class: CaptureOK, Plan: plan}
}

// tokenize converts a command-line string into an argv slice using a
// POSIX subset: whitespace splitting with single-quote, double-quote,
// and backslash handling. Unsupported shell constructs — pipes,
// redirections, `;`/`&&`/`||`, command/variable substitution,
// env-assignment prefixes, unbalanced quotes — are rejected as errors;
// nothing is ever executed or approximated.
func tokenize(s string) ([]string, error) {
	var (
		argv  []string
		cur   strings.Builder
		inTok bool
	)
	flush := func() {
		if inTok {
			argv = append(argv, cur.String())
			cur.Reset()
			inTok = false
		}
	}

	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case ' ', '\t', '\n', '\r':
			flush()
			continue
		case '|', ';', '&', '<', '>', '`', '(', ')':
			return nil, fmt.Errorf("unsupported shell metacharacter %q", c)
		case '$':
			// Command/variable substitution: `$(...)`, `${...}`, `$VAR`.
			return nil, fmt.Errorf("unsupported shell substitution")
		case '\\':
			if i+1 >= len(s) {
				return nil, fmt.Errorf("trailing backslash")
			}
			i++
			cur.WriteByte(s[i])
			inTok = true
		case '\'':
			// Single-quoted: literal until the next single quote. No
			// escapes inside.
			inTok = true
			j := i + 1
			for j < len(s) && s[j] != '\'' {
				j++
			}
			if j >= len(s) {
				return nil, fmt.Errorf("unbalanced single quote")
			}
			cur.WriteString(s[i+1 : j])
			i = j
		case '"':
			// Double-quoted: backslash escapes `"`, `\`, `$`, and `` ` ``.
			// A `$` or `` ` `` inside double quotes is substitution, which
			// we refuse.
			inTok = true
			i++
			for i < len(s) && s[i] != '"' {
				switch s[i] {
				case '\\':
					if i+1 >= len(s) {
						return nil, fmt.Errorf("trailing backslash in double quote")
					}
					nxt := s[i+1]
					if nxt == '"' || nxt == '\\' || nxt == '$' || nxt == '`' {
						cur.WriteByte(nxt)
						i += 2
					} else {
						// POSIX: backslash is literal in this case.
						cur.WriteByte('\\')
						i++
					}
				case '$', '`':
					return nil, fmt.Errorf("unsupported shell substitution inside double quotes")
				default:
					cur.WriteByte(s[i])
					i++
				}
			}
			if i >= len(s) {
				return nil, fmt.Errorf("unbalanced double quote")
			}
			// s[i] == '"'; loop's i++ moves past it.
		default:
			cur.WriteByte(c)
			inTok = true
		}
	}
	flush()

	// Reject env-assignment prefix (VAR=value before the command).
	if len(argv) > 0 {
		first := argv[0]
		if eq := strings.IndexByte(first, '='); eq > 0 {
			// A leading token containing '=' before any '/' looks like
			// a shell env prefix (FOO=bar recall query ...). The command
			// we accept is a bare `recall`.
			name := first[:eq]
			if isShellName(name) {
				return nil, fmt.Errorf("unsupported env-assignment prefix: %s", first)
			}
		}
	}

	return argv, nil
}

// isShellName reports whether s is a plausible shell variable name
// (used only to catch env-assignment prefixes like FOO=bar).
func isShellName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z':
		case c >= 'a' && c <= 'z':
		case c == '_':
		case i > 0 && c >= '0' && c <= '9':
		default:
			return false
		}
	}
	return true
}

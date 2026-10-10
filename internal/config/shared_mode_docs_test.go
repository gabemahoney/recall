package config_test

// Shared-mode docs pin: the install docs give the embedder's
// --max-batch-tokens for chunker.device_mode shared (b.88g).
//
// Scope: README.md's step 5 and docs/operator/setup.md's §5, where an
// installer fills in the sidecar args and picks the chunker's device mode.
// b.88g: both gave only the embedder args with --max-batch-tokens 8192,
// whose warm-up peak (about 20 GB) beside the chunker's 6 GB runs a 24 GB
// device out of memory in shared mode.
//
// What is pinned (sharedModeDocProblem): each section has a paragraph
// that names shared mode and gives --max-batch-tokens the value
// sharedModeBatchTokens. The value elsewhere in the doc does not count,
// nor does a paragraph that gives it without naming shared mode; the
// negative cases feed the check mutated copies of the real docs to show
// both. Wording, figures and the 8192 of the cpu and dedicated args are
// not pinned. The value, its matcher and the deploy template's pin are in
// supervisorconfig_test.go.

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// sharedModeDocSections are the install-doc sections that must give the
// shared-mode --max-batch-tokens: a path relative to this package, and
// the section's heading line.
var sharedModeDocSections = []struct{ path, heading string }{
	{"../../README.md", "### 5. Fill in `supervisor.yaml`"},
	{"../../docs/operator/setup.md", "## 5. Chunking sidecar (chunker)"},
}

var (
	// sharedModeWord matches shared mode named in prose or a config comment.
	sharedModeWord = regexp.MustCompile(`(?i)\bshared\b`)
	// paragraphBreak separates paragraphs: a line holding only whitespace.
	paragraphBreak = regexp.MustCompile(`\n[ \t]*\n`)
)

// TestSharedModeDocs_BatchTokens: each section, as shipped, gives
// --max-batch-tokens 4096 for shared mode. The check fails when the
// section's value is changed and only text before the section gives it,
// and when the section gives it without naming shared mode.
func TestSharedModeDocs_BatchTokens(t *testing.T) {
	for _, d := range sharedModeDocSections {
		b, err := os.ReadFile(d.path)
		if err != nil {
			t.Fatalf("read %s: %v", d.path, err)
		}
		doc := string(b)
		section, _ := docSection(doc, d.heading)
		cases := []struct {
			name   string
			doc    string
			wantOK bool
		}{
			{"as shipped", doc, true},
			{"value given only before the section",
				"In `shared` mode set `--max-batch-tokens` to " + sharedModeBatchTokens + ".\n\n" +
					strings.Replace(doc, section, strings.ReplaceAll(section, sharedModeBatchTokens, "8192"), 1),
				false},
			{"section never names shared mode",
				strings.Replace(doc, section, sharedModeWord.ReplaceAllString(section, "dedicated"), 1),
				false},
		}
		for _, tc := range cases {
			t.Run(filepath.Base(d.path)+"/"+tc.name, func(t *testing.T) {
				problem := sharedModeDocProblem(tc.doc, d.heading)
				if tc.wantOK && problem != "" {
					t.Errorf("%s: %s", d.path, problem)
				}
				if !tc.wantOK && problem == "" {
					t.Errorf("%s: the check passed a doc it must refuse", d.path)
				}
			})
		}
	}
}

// sharedModeDocProblem returns why doc's section under heading does not
// give --max-batch-tokens sharedModeBatchTokens for shared mode, or "".
func sharedModeDocProblem(doc, heading string) string {
	section, ok := docSection(doc, heading)
	if !ok {
		return fmt.Sprintf("no %q heading", heading)
	}
	for _, p := range paragraphBreak.Split(section, -1) {
		if !sharedModeWord.MatchString(p) {
			continue
		}
		for _, m := range maxBatchTokensValue.FindAllStringSubmatch(p, -1) {
			if m[1] == sharedModeBatchTokens {
				return ""
			}
		}
	}
	return fmt.Sprintf("no paragraph under %q names shared mode and --max-batch-tokens %s (b.88g: at 8192 the embedder's peak beside the chunker overflows a 24 GB device)", heading, sharedModeBatchTokens)
}

// docSection returns the markdown section that opens with the line
// heading, up to the next heading of its level or above. A "#" line in a
// fenced code block is no heading.
func docSection(doc, heading string) (string, bool) {
	level := len(heading) - len(strings.TrimLeft(heading, "#"))
	lines := strings.Split(doc, "\n")
	start, inFence := -1, false
	for i, line := range lines {
		if trimmed := strings.TrimSpace(line); strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		if start < 0 {
			if line == heading {
				start = i
			}
			continue
		}
		if n := len(line) - len(strings.TrimLeft(line, "#")); n > 0 && n <= level && strings.HasPrefix(line[n:], " ") {
			return strings.Join(lines[start:i], "\n"), true
		}
	}
	if start < 0 {
		return "", false
	}
	return strings.Join(lines[start:], "\n"), true
}

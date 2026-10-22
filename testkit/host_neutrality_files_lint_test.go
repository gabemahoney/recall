package testkit

// Tests: tracked paths and content must contain no internal process references.
// Commit messages are deliberately outside this guard: existing history retains
// those references and is not rewritten. The only file exception is
// internal/store/migrations/*.sql, whose bytes are pinned by migration hashes.
// All other tracked files, including binary data and these tests, are scanned.
//
// Go comments and decoded strings are checked for prose references; identifiers
// are checked for numbered requirement names and the host name. Tokenization
// keeps field selectors out of the ticket check. Patterns and planted examples
// are split so the guard never needs an exception for its own definitions.

import (
	"fmt"
	"go/scanner"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// A numbered name starts a component: at the beginning, after a separator,
// or after a lowercase letter or digit. An uppercase acronym is not a boundary.
// Captures omit the preceding character from the reported match.
const hostNeutralNumberedName = `(?:^|[\p{Ll}\p{N}]|[^\p{L}\p{N}])((?:S` + `R|RE` + `Q)[0-9]+)`
const hostNeutralHostName = `(?i:ho` + `rde)`

var hostNeutralIdentifierPattern = regexp.MustCompile(hostNeutralNumberedName + `|` + hostNeutralHostName)

// Ambiguous text also needs a trailing end, separator or uppercase component.
// Go regexps have no lookahead, so consume that boundary outside the capture;
// hostNeutralMatch still reports only the reference. Names keep the broader rule.
var hostNeutralTextPattern = regexp.MustCompile(
	`\b(?:b\.[a-z0-9]{3,}|t[0-9]+\.[a-z0-9]{3,}(?:\.[a-z0-9]{2})*)\b` +
		`|\b(?:S` + `R|RE` + `Q)-[0-9]+(?:\.[0-9]+)*\b` +
		`|\b(?:Ep` + `ic|PR` + `D|S` + `RD|Sub` + `task|be` + `e|be` + `es)\b` +
		`|` + hostNeutralNumberedName + `(?:$|[^\p{L}\p{N}]|\p{Lu})|` + hostNeutralHostName)
var hostNeutralPathPattern = regexp.MustCompile(hostNeutralTextPattern.String() + `|` + hostNeutralNumberedName +
	`|(?:^|[^\p{L}\p{N}])((?:sr|req)[0-9]+)`)

func scanHostNeutralFiles(g GitRunner, root string) (hostNeutralityScan, error) {
	return scanHostNeutralRepository(g, root, checkHostNeutralFile, nil)
}

func checkHostNeutralFile(name string, content []byte, regular bool) ([]hostNeutralityOffender, error) {
	if path.Dir(name) == "internal/store/migrations" && path.Ext(name) == ".sql" {
		return nil, nil
	}
	var offenders []hostNeutralityOffender
	if match := hostNeutralMatch([]byte(name), hostNeutralPathPattern); match != nil {
		offenders = append(offenders, hostNeutralityOffender{Path: name, Match: string(match)})
	}
	if !regular || path.Ext(name) != ".go" {
		return append(offenders, hostNeutralContentMatches(name, content, hostNeutralTextPattern)...), nil
	}

	files := token.NewFileSet()
	file := files.AddFile(name, -1, len(content))
	var lex scanner.Scanner
	var scanErr error
	lex.Init(file, content, func(pos token.Position, message string) {
		if scanErr == nil {
			scanErr = fmt.Errorf("scanning tracked Go file %s: %s: %s", name, pos, message)
		}
	}, scanner.ScanComments)
	for {
		pos, kind, literal := lex.Scan()
		if kind == token.EOF {
			break
		}
		re := hostNeutralTextPattern
		interpreted := false
		switch kind {
		case token.COMMENT:
		case token.STRING:
			interpreted = strings.HasPrefix(literal, `"`)
			decoded, err := strconv.Unquote(literal)
			if err != nil {
				return nil, fmt.Errorf("decoding tracked Go string in %s: %w", name, err)
			}
			literal = decoded
		case token.IDENT:
			re = hostNeutralIdentifierPattern
		default:
			continue
		}
		hits := hostNeutralContentMatches(name, []byte(literal), re)
		// Ignore source-position directives; diagnostics name physical lines.
		line := files.PositionFor(pos, false).Line
		for i := range hits {
			if interpreted {
				hits[i].Line = line
			} else {
				hits[i].Line += line - 1
			}
		}
		offenders = append(offenders, hits...)
	}
	return offenders, scanErr
}

func TestHostNeutralFilesRepoWide(t *testing.T) {
	root := moduleRoot(t)
	scan, err := scanHostNeutralFiles(GitRunner{}, root)
	if err != nil {
		t.Fatalf("tracked-file neutrality scan of %s could not run: %v", root, err)
	}
	pinGitStateInTestCache(t, scan.GitStateDirs)
	t.Logf("scanned %d tracked paths and their content; commit messages are outside this guard", scan.TrackedFiles)
	if len(scan.Offenders) == 0 {
		return
	}
	lines := make([]string, len(scan.Offenders))
	for i, offender := range scan.Offenders {
		lines[i] = offender.String()
	}
	t.Fatalf("%d internal process or host reference(s) in tracked paths or content:\n  %s\n"+
		"Remove the reference while preserving meaning; use descriptive identifiers and file names.",
		len(lines), strings.Join(lines, "\n  "))
}

func TestHostNeutralFilesSelfSensitivity(t *testing.T) {
	ticket := "b." + "abc"
	child := "t3." + "x7q.ab.9z"
	requirement := "S" + "R-16.1"
	request := "RE" + "Q-0"
	checksum := "h1:BuEKDfySbS" + "R4drPmRPG/7iBdf8hvFMuRexcpahXilzY="
	host := "Ho" + "RdE"
	words := []string{"E" + "pic", "P" + "RD", "SR" + "D", "Subt" + "ask", "b" + "ee", "be" + "es"}
	type hit struct {
		line  int
		match string
	}
	wordHits := make([]hit, len(words))
	for i, word := range words {
		wordHits[i] = hit{i + 1, word}
	}
	var selectors strings.Builder
	selectors.WriteString("package fixture\nfunc read() {\n")
	for _, field := range []string{"err", "buf", "log", "rec", "end", "key", "pos", "den", "num", "rat", "i64"} {
		fmt.Fprintf(&selectors, "_ = b.%s\n", field)
	}
	selectors.WriteString("}\nvar b" + "ee = 1\nvar _ = \"epic prd srd subtask beetle\"\n")
	selectors.WriteString("var _ = syscall.SIGUSR1\nvar _ = syscall.SIGUSR2\n")
	cases := []struct {
		name    string
		path    string
		content string
		link    bool
		want    []hit
	}{
		{
			name: "ticket-text", path: "notes.md", content: ticket + "\n" + child,
			want: []hit{{1, ticket}, {2, child}},
		},
		{
			name: "requirement-text", path: "Makefile", content: "# " + requirement + "\n# " + request,
			want: []hit{{1, requirement}, {2, request}},
		},
		{
			name: "checksum", path: "go.sum", content: "golang.org/x/text v0.19.0/go.mod " + checksum + "\n",
		},
		{
			name: "numbered-component-text", path: "go.sum",
			content: "TestRE" + "Q0_Read\ncheck_S" + "R161\nS" + "R8Matrix\nTestS" + "R9_Read\n" +
				checksum + " S" + "R12.\n",
			want: []hit{{1, "RE" + "Q0"}, {2, "S" + "R161"}, {3, "S" + "R8"}, {4, "S" + "R9"}, {5, "S" + "R12"}},
		},
		{
			name: "workflow-words", path: ".gitignore", content: strings.Join(words, "\n"), want: wordHits,
		},
		{
			name: "go-prose", path: "fixture.go",
			content: "package fixture\n// " + ticket + "\n/*\n" + requirement + " */\nvar _ = " +
				strconv.Quote(words[0]) + "\nvar _ = `neutral\n" + child + "`\n",
			want: []hit{{2, ticket}, {4, requirement}, {5, words[0]}, {7, child}},
		},
		{
			name: "go-escaped-strings", path: "fixture.go",
			content: "package fixture\nvar _ = " + strconv.Quote("\n"+ticket) + "\nvar _ = \"\\u0062" + ".abc\"\n",
			want:    []hit{{2, ticket}, {3, ticket}},
		},
		{
			name: "go-identifiers", path: "fixture.go",
			content: "package fixture\nfunc TestRE" + "Q0_Read() {}\nvar check_S" + "R161 = 1\nvar S" + "R8Matrix = 1\nfunc TestS" + "R9_Read() {}\n" +
				"var check_S" + "R161lower = 1\n",
			want: []hit{{2, "RE" + "Q0"}, {3, "S" + "R161"}, {4, "S" + "R8"}, {5, "S" + "R9"}, {6, "S" + "R161"}},
		},
		{
			name: "host-identifier", path: "fixture.go",
			content: "package fixture\nvar Batc" + "hOr" + "der = 1\n", want: []hit{{2, "hO" + "rde"}},
		},
		{
			name: "ticket-path", path: "results/" + ticket + ".json", content: "{}", want: []hit{{0, ticket}},
		},
		{
			name: "numbered-path", path: "pkg/s" + "r9_isolation_test.go", content: "package fixture\n",
			want: []hit{{0, "s" + "r9"}},
		},
		{
			name: "embedded-numbered-path", path: "pkg/s" + "r91lower_test.go", content: "package fixture\n",
			want: []hit{{0, "s" + "r91"}},
		},
		{
			name: "embedded-uppercase-path", path: "pkg/S" + "R91lower_test.go", content: "package fixture\n",
			want: []hit{{0, "S" + "R91"}},
		},
		{
			name: "workflow-path", path: "docs/" + words[3] + "/notes.md", content: "neutral", want: []hit{{0, words[3]}},
		},
		{
			name: "host-path-and-text", path: "hosts/" + host + ".cfg", content: host, want: []hit{{0, host}, {1, host}},
		},
		{
			name: "binary-content", path: "blob.wasm", content: "\x00\xff\n\x00" + ticket + "\x00", want: []hit{{2, ticket}},
		},
		{
			name: "symlink-target", path: "pointer.go", content: "../" + ticket, link: true, want: []hit{{1, ticket}},
		},
		{
			name: "selectors-signals-and-neutral-words", path: "fixture.go", content: selectors.String(),
		},
		{
			name: "pinned-migration", path: "internal/store/migrations/001.sql", content: requirement,
		},
		{
			name: "migration-neighbor", path: "internal/store/migrations/notes.md", content: requirement, want: []hit{{1, requirement}},
		},
		{
			name: "other-sql", path: "fixtures/001.sql", content: requirement, want: []hit{{1, requirement}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			repo := newHostNeutralRepo(t)
			if c.link {
				if err := os.Symlink(c.content, filepath.Join(repo.dir, c.path)); err != nil {
					t.Fatal(err)
				}
				repo.git("add", "--", c.path)
			} else {
				repo.stage(c.path, []byte(c.content))
			}
			want := make([]hostNeutralityOffender, len(c.want))
			for i, h := range c.want {
				want[i] = hostNeutralityOffender{Path: c.path, Line: h.line, Match: h.match}
			}
			scan, err := scanHostNeutralFiles(GitRunner{}, repo.dir)
			requireHostNeutralOffenders(t, scan, err, want...)
			if scan.TrackedFiles != 1 || scan.Commits != 0 {
				t.Errorf("scanned %d tracked files and %d commits, want 1 and 0", scan.TrackedFiles, scan.Commits)
			}
		})
	}

	t.Run("tracked-content-only", func(t *testing.T) {
		repo := newHostNeutralRepo(t)
		repo.stage("readme.txt", hostNeutralClean)
		repo.commit(ticket + " " + requirement + " " + host)
		repo.write(".scratch/notes.md", []byte(ticket))
		repo.stage("removed.txt", []byte(ticket))
		if err := os.Remove(filepath.Join(repo.dir, "removed.txt")); err != nil {
			t.Fatal(err)
		}
		scan, err := scanHostNeutralFiles(GitRunner{}, repo.dir)
		requireHostNeutralOffenders(t, scan, err)
		if scan.TrackedFiles != 2 || scan.Commits != 0 {
			t.Errorf("scanned %d tracked files and %d commits, want 2 and 0", scan.TrackedFiles, scan.Commits)
		}
	})

	t.Run("invalid-go-refused", func(t *testing.T) {
		repo := newHostNeutralRepo(t)
		repo.stage("broken.go", []byte("package fixture\nvar _ = `unterminated"))
		if _, err := scanHostNeutralFiles(GitRunner{}, repo.dir); err == nil {
			t.Fatal("scan accepted a Go file it could not tokenize")
		}
	})
}

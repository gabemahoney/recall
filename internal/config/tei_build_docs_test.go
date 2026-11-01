package config_test

// TEI build docs pin: README.md's step 3 tells an installer whose Git
// rewrites GitHub HTTPS URLs to SSH how to finish the TEI cargo build.
// Cargo's built-in Git fetch of TEI's GitHub-hosted dependencies can fail
// to authenticate after such a rewrite; CARGO_NET_GIT_FETCH_WITH_CLI=true
// makes Cargo fetch with the host's git instead.
//
// What is pinned: the step 3 section names insteadOf (in any case, as git
// config keys are) and CARGO_NET_GIT_FETCH_WITH_CLI=true. Wording, and
// where in step 3 the note sits, are not pinned.

import (
	"os"
	"regexp"
	"testing"
)

// teiBuildDocHeading is README.md's step that builds the TEI embedder.
const teiBuildDocHeading = "### 3. Get the sidecar binaries"

// teiGitFetchFacts are what step 3 must name: the Git rewrite that sends
// Cargo's GitHub fetches over SSH, and the setting that works around it.
var teiGitFetchFacts = []*regexp.Regexp{
	regexp.MustCompile(`(?i)insteadof`),
	regexp.MustCompile(`CARGO_NET_GIT_FETCH_WITH_CLI=true`),
}

func TestTEIBuildDocs_GitFetchWithCLI(t *testing.T) {
	b, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	section, ok := docSection(string(b), teiBuildDocHeading)
	if !ok {
		t.Fatalf("README.md has no %q heading", teiBuildDocHeading)
	}
	for _, re := range teiGitFetchFacts {
		if !re.MatchString(section) {
			t.Errorf("README.md under %q does not match %s: a host whose Git rewrites GitHub HTTPS to SSH needs CARGO_NET_GIT_FETCH_WITH_CLI=true for the TEI build", teiBuildDocHeading, re)
		}
	}
}

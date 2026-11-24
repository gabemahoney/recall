package config_test

// TEI build docs pin: setup.md's Install troubleshooting tells an installer whose Git
// rewrites GitHub HTTPS URLs to SSH how to finish the TEI cargo build.
// Cargo's built-in Git fetch of TEI's GitHub-hosted dependencies can fail
// to authenticate after such a rewrite; CARGO_NET_GIT_FETCH_WITH_CLI=true
// makes Cargo fetch with the host's git instead.
//
// What is pinned: troubleshooting names insteadOf (in any case, as git
// config keys are) and CARGO_NET_GIT_FETCH_WITH_CLI=true; README install
// steps carry neither workaround. Wording within troubleshooting is not pinned.

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

const teiBuildDocHeading = "## Install troubleshooting"

// teiGitFetchFacts are what troubleshooting must name: the Git rewrite that sends
// Cargo's GitHub fetches over SSH, and the setting that works around it.
var teiGitFetchFacts = []*regexp.Regexp{
	regexp.MustCompile(`(?i)insteadof`),
	regexp.MustCompile(`CARGO_NET_GIT_FETCH_WITH_CLI=true`),
}

func TestTEIBuildDocs_GitFetchWithCLI(t *testing.T) {
	b, err := os.ReadFile("../../docs/operator/setup.md")
	if err != nil {
		t.Fatalf("read setup.md: %v", err)
	}
	section, ok := docSection(string(b), teiBuildDocHeading)
	if !ok {
		t.Fatalf("setup.md has no %q heading", teiBuildDocHeading)
	}
	for _, re := range teiGitFetchFacts {
		if !re.MatchString(section) {
			t.Errorf("setup.md under %q does not match %s", teiBuildDocHeading, re)
		}
	}
	readme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, re := range teiGitFetchFacts {
		if re.Match(readme) {
			t.Errorf("README.md still carries install workaround %s", re)
		}
	}
	if !strings.Contains(string(readme), "(docs/operator/setup.md#install-troubleshooting)") {
		t.Fatal("README.md lost its install troubleshooting link")
	}
}

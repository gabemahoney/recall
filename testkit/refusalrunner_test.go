package testkit

// Sensitivity of CheckRefusal (refusalrunner.go): the acceptance tests
// only ever see it pass, so this file proves each broken result is
// reported and names its surface. The executors are exercised by the
// acceptance tests that use them.

import (
	"strings"
	"testing"
)

func TestCheckRefusal_ReportsEachProblemBySurface(t *testing.T) {
	const want = "refused for a reason"
	good := func() map[string]RefusalResult {
		return map[string]RefusalResult{
			StatusSurfaceCLI: {Surface: StatusSurfaceCLI, Text: CLIRefusalPrefix + want, ExitCode: 1},
			StatusSurfaceMCP: {Surface: StatusSurfaceMCP, Text: want, IsError: true},
		}
	}
	if err := CheckRefusal(good(), want); err != nil {
		t.Fatalf("CheckRefusal on a matching pair: %v", err)
	}
	if err := CheckRefusal(good(), ""); err != nil {
		t.Fatalf("CheckRefusal on a matching pair, no expected text: %v", err)
	}

	cases := []struct {
		name    string
		surface string
		mutate  func(*RefusalResult)
		want    string
		report  string
	}{
		{"CLI exited zero", StatusSurfaceCLI, func(r *RefusalResult) { r.ExitCode = 0 }, want, "not refused"},
		{"MCP not a tool error", StatusSurfaceMCP, func(r *RefusalResult) { r.IsError = false }, want, "not refused"},
		{"CLI printed a payload", StatusSurfaceCLI, func(r *RefusalResult) { r.Payload = true }, want, "payload"},
		{"MCP returned a payload", StatusSurfaceMCP, func(r *RefusalResult) { r.Payload = true }, want, "payload"},
		{"CLI text lacks the prefix", StatusSurfaceCLI, func(r *RefusalResult) { r.Text = want }, want, "prefix"},
		{"CLI text carries an extra line", StatusSurfaceCLI, func(r *RefusalResult) { r.Text += "\nrequest_id: x" }, "", "diverges"},
		{"MCP text differs", StatusSurfaceMCP, func(r *RefusalResult) { r.Text = want + "." }, "", "diverges"},
		{"both differ from the expected text", StatusSurfaceMCP, func(r *RefusalResult) {}, "another reason", "want"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			results := good()
			r := results[tc.surface]
			tc.mutate(&r)
			results[tc.surface] = r
			err := CheckRefusal(results, tc.want)
			if err == nil {
				t.Fatal("CheckRefusal returned nil; want a report")
			}
			if msg := err.Error(); !strings.Contains(msg, tc.report) || !strings.Contains(msg, `"`+tc.surface+`"`) {
				t.Errorf("report %q does not name surface %q with %q", msg, tc.surface, tc.report)
			}
		})
	}

	if err := CheckRefusal(nil, want); err == nil {
		t.Error("CheckRefusal(nil) returned nil; want an error")
	}
}

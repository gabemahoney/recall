package main

// End-to-end CLI tests for `recall annotate`. Drives
// Execute in-process against a testkit-loaded state directory, the same
// harness the query tests use (see query_e2e_test.go). Every test loads
// the seed corpus, so ItemRef by internal ID and by (source, external-id)
// have live rows to attach against.
//
// Filter grammar: the cross-invocation flow
// requires "annotate a tag, then filter for that tag and find the
// item." Under the amended grammar `recall query`
// still has exactly one predicate flag — `--filter <key>[=<value>]` —
// and no `--tag` sibling (that decision stands). Tags are filterable
// through the BARE key-exists form `--filter <tag>` (no `=`), which
// matches the (kind=tag,key=<t>,value="") annotation row through
// core.Filter.matchesPair's kind-agnostic path regardless of value.
// `--filter <tag>=` remains a distinct, narrower strict-empty-equality
// predicate.
//
// Fixture discipline: no corpus literals — every item name, source,
// scope, or timestamp comes through testkit constants or Handle lookups.
// Tag names and --set keys/values are freshly minted per-test literals;
// they are not corpus content, so the linter's deny-set never covers
// them.

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// Serial: checks the one-shot writer with invalid in-process backend settings.
func TestAnnotateE2E_SemanticOff(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
	t.Setenv(config.EmbedderEnvVar, "invalid-tier")
	t.Setenv(config.TEIEndpointEnvVar, "://invalid")
	t.Setenv(config.LLMEndpointEnvVar, "://invalid")
	target := h.Item(testkit.ItemInfraCanaryFlag)
	args := []string{"--state-dir", h.StateDir, "annotate", strconv.FormatInt(target.ID, 10), "--tag", "semantic-off-write", "--json"}
	code, out, diag := runAnnotateX(t, args...)
	if code != 0 || diag != "" {
		t.Fatalf("off annotate: exit=%d stdout=%q stderr=%q", code, out, diag)
	}
	code, envs, diag := queryTagJSONX(t, h.StateDir, "semantic-off-write")
	if code != 0 || diag != "" {
		t.Fatalf("off annotated query: exit=%d stderr=%q", code, diag)
	}
	if ids := envelopeIDsX(envs); len(ids) != 1 {
		t.Fatalf("annotation matched %v; want only %d", ids, target.ID)
	} else if _, ok := ids[target.ID]; !ok {
		t.Fatalf("annotation missing %d", target.ID)
	}
	testkit.SeedUpgradeState(t, h.Store.DB(), 1, 2)
	code, out, diag = runAnnotateX(t, args...)
	want := availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 1, Total: 2})
	if code != 1 || out != "" || diag != testkit.CLIRefusalPrefix+want+"\n" {
		t.Fatalf("off upgrade annotate: exit=%d stdout=%q stderr=%q", code, out, diag)
	}
	// An undeclared connector caller remains unauthorized, ahead of upgrade.
	testkit.ConnectorsSingleDisabled(filepath.Join(t.TempDir(), "unused.jsonl")).Write(t, h.StateDir)
	testkit.VisibilityEmpty().Write(t, h.StateDir)
	code, out, diag = runAnnotateX(t, args...)
	if code != 1 || out != "" || diag != testkit.CLIRefusalPrefix+core.RefusalAdminCallerRequired+"\n" {
		t.Fatalf("off access gate: exit=%d stdout=%q stderr=%q", code, out, diag)
	}
}

// tagFilterX renders the pinned "tag T" expression as the --filter
// argument: the BARE key-exists token. Centralised so a future
// grammar change touches one line and every dependent test moves with it.
func tagFilterX(tag string) string { return tag }

// kvFilterX renders a --filter key=value pair.
func kvFilterX(key, val string) string { return key + "=" + val }

// runAnnotateX is a thin alias over run() so annotate-specific test
// sites read as intent-first. Suffix X keeps helpers clear of the B/L
// suffix families used by browse and lexical e2e tests in this package.
func runAnnotateX(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	return run(t, args...)
}

// Annotate remains a write command even when the live WAL supports CLI reads.
func TestAnnotateE2E_ReadOnlyStillRefuses(t *testing.T) {
	testkit.SkipIfRoot(t)
	isolate(t)
	t.Setenv(config.QueryLogEnvVar, "off")
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraCanaryFlag)
	args := []string{"--state-dir", h.StateDir, "annotate", strconv.FormatInt(target.ID, 10), "--tag", "readonly-scope-control"}
	testkit.PrepareReadOnlyWAL(t, h, false, nil)
	before := testkit.SnapshotDir(t, h.StateDir)
	code, out, diag := runAnnotateX(t, args...)
	if code != 1 || out != "" || !strings.Contains(diag, strconv.Quote(h.StateDir)+" (from --state-dir flag) is not writable:") {
		t.Errorf("read-only annotate: exit=%d stdout=%q stderr=%q; want write-access refusal", code, out, diag)
	}
	if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
		t.Errorf("refused annotate changed state: %v", diff)
	}
}

// queryTagJSONX runs `recall query --filter <tag> --json` against
// stateDir and returns the decoded envelope list plus exit/stderr.
// Every filterability assertion in this file goes through this helper
// so the pinned tag→pair grammar has exactly one call site.
func queryTagJSONX(t *testing.T, stateDir, tag string) (int, []map[string]any, string) {
	t.Helper()
	code, stdout, stderr := run(t,
		"--state-dir", stateDir,
		"query",
		"--filter", tagFilterX(tag),
		"--json",
	)
	if code != 0 {
		return code, nil, stderr
	}
	envs := unmarshalQueryPage(t, stdout)
	return code, envs, stderr
}

// queryKVJSONX runs `recall query --filter key=value --json` and
// returns decoded envelopes.
func queryKVJSONX(t *testing.T, stateDir, key, val string) (int, []map[string]any, string) {
	t.Helper()
	code, stdout, stderr := run(t,
		"--state-dir", stateDir,
		"query",
		"--filter", kvFilterX(key, val),
		"--json",
	)
	if code != 0 {
		return code, nil, stderr
	}
	envs := unmarshalQueryPage(t, stdout)
	return code, envs, stderr
}

// envelopeIDsX projects a decoded envelope list into the set of
// internal item IDs so a test can assert "the annotated item is in the
// result" independent of ordering.
func envelopeIDsX(envs []map[string]any) map[int64]struct{} {
	out := make(map[int64]struct{}, len(envs))
	for _, e := range envs {
		out[itemIDFromEnvelopeB(e)] = struct{}{}
	}
	return out
}

// TestAnnotateE2E_ByInternalID_FilterFinds pins the by-internal-ID
// reference form: annotate one corpus item with a fresh tag, then the
// separate `recall query --filter <tag> --json` invocation against the
// same state dir returns that item's envelope.
func TestAnnotateE2E_ByInternalID_FilterFinds(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	target := h.Item(testkit.ItemInfraOncallBoot)
	tag := "e9-xf-internal-tag"

	code, stdout, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--tag", tag,
	)
	if code != 0 {
		t.Fatalf("annotate by internal id exit %d. stdout=%q stderr=%q", code, stdout, stderr)
	}

	qCode, envs, qErr := queryTagJSONX(t, h.StateDir, tag)
	if qCode != 0 {
		t.Fatalf("query after annotate exit %d. stderr=%q", qCode, qErr)
	}
	ids := envelopeIDsX(envs)
	if _, ok := ids[target.ID]; !ok {
		t.Fatalf("tag %q must filter the annotated item %d; got envelope IDs %v", tag, target.ID, ids)
	}
}

// TestAnnotateE2E_ByExternalRef_FilterFinds pins the (source,
// external-id) reference form. --source/--external-id together resolve
// the same live item and the filterability contract holds identically.
func TestAnnotateE2E_ByExternalRef_FilterFinds(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	target := h.Item(testkit.ItemInfraTerraDrift)
	tag := "e9-xf-external-tag"

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate",
		"--source", target.Source,
		"--external-id", target.ExternalID,
		"--tag", tag,
	)
	if code != 0 {
		t.Fatalf("annotate by external ref exit %d. stderr=%q", code, stderr)
	}

	qCode, envs, qErr := queryTagJSONX(t, h.StateDir, tag)
	if qCode != 0 {
		t.Fatalf("query after annotate exit %d. stderr=%q", qCode, qErr)
	}
	ids := envelopeIDsX(envs)
	if _, ok := ids[target.ID]; !ok {
		t.Fatalf("tag %q must filter the annotated item %d; got envelope IDs %v", tag, target.ID, ids)
	}
}

// TestAnnotateE2E_RepeatableTagsAndSets_AllLand pins that repeated
// --tag and --set flags in a single invocation all land — verified by
// filterability rather than exit-code alone, by design.
func TestAnnotateE2E_RepeatableTagsAndSets_AllLand(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	target := h.Item(testkit.ItemInfraCanaryFlag)
	tags := []string{"e9-xf-tagA", "e9-xf-tagB", "e9-xf-tagC"}
	entries := [][2]string{
		{"e9-xf-keyA", "vA"},
		{"e9-xf-keyB", "vB"},
	}

	args := []string{
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
	}
	for _, tg := range tags {
		args = append(args, "--tag", tg)
	}
	for _, e := range entries {
		args = append(args, "--set", e[0]+"="+e[1])
	}
	code, _, stderr := runAnnotateX(t, args...)
	if code != 0 {
		t.Fatalf("annotate repeatable exit %d. stderr=%q", code, stderr)
	}

	// Every tag is independently filterable.
	for _, tg := range tags {
		qCode, envs, qErr := queryTagJSONX(t, h.StateDir, tg)
		if qCode != 0 {
			t.Fatalf("query --filter %s exit %d. stderr=%q", tg, qCode, qErr)
		}
		ids := envelopeIDsX(envs)
		if _, ok := ids[target.ID]; !ok {
			t.Fatalf("repeated --tag %q missing from filter result; ids=%v", tg, ids)
		}
	}
	// Every entry is independently filterable.
	for _, e := range entries {
		qCode, envs, qErr := queryKVJSONX(t, h.StateDir, e[0], e[1])
		if qCode != 0 {
			t.Fatalf("query --filter %s=%s exit %d. stderr=%q", e[0], e[1], qCode, qErr)
		}
		ids := envelopeIDsX(envs)
		if _, ok := ids[target.ID]; !ok {
			t.Fatalf("repeated --set %s=%s missing from filter result; ids=%v", e[0], e[1], ids)
		}
	}
}

// TestAnnotateE2E_MixedTagAndSet exercises the mixed --tag+--set call
// shape and asserts both surfaces land through filter checks.
func TestAnnotateE2E_MixedTagAndSet(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	target := h.Item(testkit.ItemInfraPostgresVac)
	tag := "e9-xf-mixed-tag"
	key, val := "e9-xf-mixed-key", "mixed-val"

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--tag", tag,
		"--set", key+"="+val,
	)
	if code != 0 {
		t.Fatalf("mixed annotate exit %d. stderr=%q", code, stderr)
	}

	_, tagEnvs, _ := queryTagJSONX(t, h.StateDir, tag)
	if _, ok := envelopeIDsX(tagEnvs)[target.ID]; !ok {
		t.Fatalf("mixed --tag %q missing from filter result", tag)
	}
	_, kvEnvs, _ := queryKVJSONX(t, h.StateDir, key, val)
	if _, ok := envelopeIDsX(kvEnvs)[target.ID]; !ok {
		t.Fatalf("mixed --set %s=%s missing from filter result", key, val)
	}
}

// TestAnnotateE2E_SetValueContainsEquals_RoundTrip pins the first-`=`
// split contract: a --set value carrying its own `=` round-trips
// verbatim through the CLI + filter grammar. If the parser split on
// the LAST `=` instead of the FIRST, the value would be truncated and
// the query with the full value would miss.
func TestAnnotateE2E_SetValueContainsEquals_RoundTrip(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	target := h.Item(testkit.ItemInfraRedisFail)
	key := "e9-xf-equals-key"
	// Value contains multiple `=` signs. First-`=` split makes key=<KEY>
	// and value=<VAL_WITH_EQUALS>; a wrong-split would fail the assertion
	// below because the query filter carries the value verbatim.
	val := "prefix=middle=suffix"

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--set", key+"="+val,
	)
	if code != 0 {
		t.Fatalf("annotate --set with =-in-value exit %d. stderr=%q", code, stderr)
	}

	_, envs, _ := queryKVJSONX(t, h.StateDir, key, val)
	if _, ok := envelopeIDsX(envs)[target.ID]; !ok {
		t.Fatalf("first-= split broken: --filter %s=%s did not match item %d",
			key, val, target.ID)
	}
}

// TestAnnotateE2E_SuccessExit0 pins the base success exit code.
func TestAnnotateE2E_SuccessExit0(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraDeployRetro)

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--tag", "e9-xf-success",
	)
	if code != 0 {
		t.Fatalf("annotate success must exit 0, got %d. stderr=%q", code, stderr)
	}
}

// TestAnnotateE2E_UnknownItem_NonZeroWithCoreMessage pins that an
// unknown internal ID exits non-zero and the core's not-found wording
// makes it through to stderr intact (reshapeAnnotateError passes it
// verbatim — only Empty and Invalid input errors are rewritten).
func TestAnnotateE2E_UnknownItem_NonZeroWithCoreMessage(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	// A very large ID guaranteed to not exist in the corpus.
	const missingID int64 = 999_999_999

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(missingID, 10),
		"--tag", "e9-xf-missing",
	)
	if code == 0 {
		t.Fatalf("annotate on unknown item must exit non-zero")
	}
	if !strings.Contains(stderr, "item not found") {
		t.Fatalf("stderr must carry core not-found wording, got %q", stderr)
	}
	if !strings.Contains(stderr, strconv.FormatInt(missingID, 10)) {
		t.Fatalf("stderr must name the missing internal id, got %q", stderr)
	}
}

// TestAnnotateE2E_UnknownExternalRef_NonZeroWithCoreMessage does the
// same for the (source, external-id) form so both not-found variants
// are exercised through the CLI.
func TestAnnotateE2E_UnknownExternalRef_NonZeroWithCoreMessage(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate",
		"--source", testkit.SourceSlackfake,
		"--external-id", "e9-xf-no-such-external-id",
		"--tag", "e9-xf-missing",
	)
	if code == 0 {
		t.Fatalf("annotate on unknown external ref must exit non-zero")
	}
	if !strings.Contains(stderr, "item not found") {
		t.Fatalf("stderr must carry core not-found wording, got %q", stderr)
	}
	if !strings.Contains(stderr, "e9-xf-no-such-external-id") {
		t.Fatalf("stderr must name the missing external id, got %q", stderr)
	}
}

// TestAnnotateE2E_MalformedSet_ParseLevelNoCoreCall pins the
// parse-level rejection contract for --set:
//
//   - A --set argument with no `=` exits non-zero and stderr names --set.
//   - A --set argument with an empty key ("=value") exits non-zero and
//     stderr names --set.
//   - In BOTH cases no annotation row lands — proved by attaching a
//     valid --tag in the same invocation and confirming the follow-up
//     query with that tag as a filter finds nothing. If the parse
//     rejection happened AFTER the core call, the tag would land and
//     the query would return the item.
func TestAnnotateE2E_MalformedSet_ParseLevelNoCoreCall(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraKernelCVE)

	cases := []struct {
		name   string
		badSet string
		tag    string
	}{
		{"no_equals", "keywithoutequals", "e9-xf-noeq-witness"},
		{"empty_key", "=valuewithoutkey", "e9-xf-emptykey-witness"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			code, _, stderr := runAnnotateX(t,
				"--state-dir", h.StateDir,
				"annotate", strconv.FormatInt(target.ID, 10),
				// Tag paired with a bad --set: if parse aborts first,
				// the tag never lands. If parse ran AFTER core, the
				// tag would land and the follow-up filter would find
				// the item.
				"--tag", tc.tag,
				"--set", tc.badSet,
			)
			if code == 0 {
				t.Fatalf("malformed --set %q must exit non-zero", tc.badSet)
			}
			if !strings.Contains(stderr, "--set") {
				t.Fatalf("stderr must name --set for %q, got %q", tc.badSet, stderr)
			}

			// Proof-of-no-write: query with the witness tag as filter
			// must return an empty envelope list.
			qCode, envs, qErr := queryTagJSONX(t, h.StateDir, tc.tag)
			if qCode != 0 {
				t.Fatalf("witness query exit %d. stderr=%q", qCode, qErr)
			}
			if _, ok := envelopeIDsX(envs)[target.ID]; ok {
				t.Fatalf("parse rejection of --set %q must be pre-core: witness tag %q leaked into store",
					tc.badSet, tc.tag)
			}
		})
	}
}

// TestAnnotateE2E_BothRefFormsConflict pins the both-forms-at-once
// conflict: supplying a positional item id AND --source/--external-id
// exits non-zero with a message naming the mutual exclusion.
func TestAnnotateE2E_BothRefFormsConflict(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraCostAlert)

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--source", target.Source,
		"--external-id", target.ExternalID,
		"--tag", "e9-xf-conflict",
	)
	if code == 0 {
		t.Fatalf("both-ref-forms-at-once must exit non-zero")
	}
	if !strings.Contains(stderr, "mutually exclusive") {
		t.Fatalf("stderr must name the mutual exclusion, got %q", stderr)
	}
	// A conflict is a pre-core parse rejection: the tag must not land.
	qCode, envs, qErr := queryTagJSONX(t, h.StateDir, "e9-xf-conflict")
	if qCode != 0 {
		t.Fatalf("witness query exit %d. stderr=%q", qCode, qErr)
	}
	if _, ok := envelopeIDsX(envs)[target.ID]; ok {
		t.Fatalf("conflict rejection must be pre-core: witness tag leaked into store")
	}
}

// TestAnnotateE2E_EmptyInvocation_RejectedPayload pins the "no --tag,
// no --set" rejected-payload contract. reshapeAnnotateError rewrites
// core.EmptyAnnotateError into "at least one --tag or --set is required"
// so the operator sees the CLI-flag wording rather than the core's
// internal function-name spelling.
func TestAnnotateE2E_EmptyInvocation_RejectedPayload(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraCacheWarmup)

	code, _, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
	)
	if code == 0 {
		t.Fatalf("empty --tag/--set invocation must exit non-zero")
	}
	if !strings.Contains(stderr, "--tag") || !strings.Contains(stderr, "--set") {
		t.Fatalf("empty-payload rejection must name both --tag and --set, got %q", stderr)
	}
}

// TestAnnotateE2E_TextOutputContract golden-pins the human-confirmation
// shape from render.go, including the idempotent-no-op reporting on a
// second identical annotate. Substrings are matched (not full-line
// equality) so unrelated future additions don't force a churn edit,
// but every required contract line is asserted.
func TestAnnotateE2E_TextOutputContract(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraRunbookMerge)
	tag := "e9-xf-text-contract-tag"
	key, val := "e9-xf-text-key", "text-val"

	// First invocation: everything lands new.
	code1, stdout1, stderr1 := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--tag", tag,
		"--set", key+"="+val,
	)
	if code1 != 0 {
		t.Fatalf("first annotate exit %d. stderr=%q", code1, stderr1)
	}
	header := fmt.Sprintf("annotated item %d", target.ID)
	if !strings.Contains(stdout1, header) {
		t.Fatalf("confirmation must start with %q, got %q", header, stdout1)
	}
	wantAttachedTag := fmt.Sprintf("attached tag %q", tag)
	if !strings.Contains(stdout1, wantAttachedTag) {
		t.Fatalf("new-tag line %q missing from stdout %q", wantAttachedTag, stdout1)
	}
	wantAttachedEntry := fmt.Sprintf("attached %s=%q", key, val)
	if !strings.Contains(stdout1, wantAttachedEntry) {
		t.Fatalf("new-entry line %q missing from stdout %q", wantAttachedEntry, stdout1)
	}

	// Second invocation with identical --tag AND identical --set:
	// both must succeed AND be reported as idempotent no-ops.
	code2, stdout2, stderr2 := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--tag", tag,
		"--set", key+"="+val,
	)
	if code2 != 0 {
		t.Fatalf("second (idempotent) annotate exit %d. stderr=%q", code2, stderr2)
	}
	wantNoOpTag := fmt.Sprintf("tag %q already attached (no-op)", tag)
	if !strings.Contains(stdout2, wantNoOpTag) {
		t.Fatalf("no-op tag line %q missing from repeat stdout %q", wantNoOpTag, stdout2)
	}
	wantNoOpEntry := fmt.Sprintf("entry %s=%q already attached (no-op)", key, val)
	if !strings.Contains(stdout2, wantNoOpEntry) {
		t.Fatalf("no-op entry line %q missing from repeat stdout %q", wantNoOpEntry, stdout2)
	}
	// A no-op must NOT be re-reported as attached: guards against a
	// renderer that emits BOTH lines for every input.
	if strings.Contains(stdout2, wantAttachedTag) {
		t.Fatalf("repeat stdout must not re-report tag as attached, got %q", stdout2)
	}
	if strings.Contains(stdout2, wantAttachedEntry) {
		t.Fatalf("repeat stdout must not re-report entry as attached, got %q", stdout2)
	}
}

// TestAnnotateE2E_JSONEnvelopeShape golden-pins the --json envelope
// shape. core.AnnotateResult / AnnotateEntry carry snake_case json tags
// matching coretype.Envelope's convention (item_id, new_tags,
// existing_tags, new_entries, existing_entries; entry {key,value}) so
// the MCP parity surface inherits the same wire shape. If a
// future edit renames a field, this test fails and the mirror surface
// is renegotiated deliberately.
func TestAnnotateE2E_JSONEnvelopeShape(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraStorageCompact)
	tag := "e9-xf-json-tag"
	key, val := "e9-xf-json-key", "json-val"

	code, stdout, stderr := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--tag", tag,
		"--set", key+"="+val,
		"--json",
	)
	if code != 0 {
		t.Fatalf("annotate --json exit %d. stderr=%q", code, stderr)
	}

	var env map[string]any
	if err := json.Unmarshal([]byte(stdout), &env); err != nil {
		t.Fatalf("stdout must be a JSON object: %v (%q)", err, stdout)
	}
	// Required top-level keys (snake_case, matching coretype.Envelope).
	for _, k := range []string{"item_id", "new_tags", "existing_tags", "new_entries", "existing_entries"} {
		if _, ok := env[k]; !ok {
			t.Fatalf("--json envelope missing key %q; got %v", k, env)
		}
	}
	// item_id is the resolved internal ID.
	gotID, ok := env["item_id"].(float64)
	if !ok {
		t.Fatalf("item_id must be a JSON number, got %v (%T)", env["item_id"], env["item_id"])
	}
	if int64(gotID) != target.ID {
		t.Fatalf("item_id = %d, want %d", int64(gotID), target.ID)
	}
	// new_tags carries the input tag verbatim.
	newTags, ok := env["new_tags"].([]any)
	if !ok || len(newTags) != 1 || newTags[0].(string) != tag {
		t.Fatalf("new_tags = %v, want [%q]", env["new_tags"], tag)
	}
	// new_entries is a list of {key,value} objects.
	newEntries, ok := env["new_entries"].([]any)
	if !ok || len(newEntries) != 1 {
		t.Fatalf("new_entries = %v, want single-entry list", env["new_entries"])
	}
	e0, ok := newEntries[0].(map[string]any)
	if !ok {
		t.Fatalf("new_entries[0] not an object: %v", newEntries[0])
	}
	if e0["key"] != key || e0["value"] != val {
		t.Fatalf("new_entries[0] = %v, want key=%q value=%q", e0, key, val)
	}
}

// TestAnnotateE2E_TagPersistsAcrossInvocations checks durability: load corpus
// into a temp state dir, run
// `recall annotate <ref> --tag <T>`, then a SEPARATE `recall query
// --json` invocation with `--filter <T>` against the same state dir
// returns exactly the annotated item — cross-invocation durability of
// the synchronous write.
func TestAnnotateE2E_TagPersistsAcrossInvocations(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraOnboardingDocs)
	tag := "annotation-cross-invocation"

	// Invocation 1: annotate.
	code1, _, stderr1 := runAnnotateX(t,
		"--state-dir", h.StateDir,
		"annotate", strconv.FormatInt(target.ID, 10),
		"--tag", tag,
	)
	if code1 != 0 {
		t.Fatalf("annotate exit %d. stderr=%q", code1, stderr1)
	}

	// Invocation 2: query, separate Execute call — a fresh Store.Open
	// against the same state dir. The synchronous-visibility contract
	// (core/annotate.go's doc block) requires the write to be visible.
	qCode, envs, qErr := queryTagJSONX(t, h.StateDir, tag)
	if qCode != 0 {
		t.Fatalf("query exit %d. stderr=%q", qCode, qErr)
	}
	if len(envs) == 0 {
		t.Fatalf("cross-invocation annotation: query for --filter %s returned no envelopes; write did not survive the process boundary",
			tag)
	}
	ids := envelopeIDsX(envs)
	if _, ok := ids[target.ID]; !ok {
		t.Fatalf("cross-invocation annotation: annotated item %d missing from filter result; ids=%v", target.ID, ids)
	}
}

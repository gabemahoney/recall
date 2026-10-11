package core_test

// Scope: the shared Topic tier table (Topics SRD SR-7.1 to SR-7.4,
// SR-17.5): the catalogue texts, each tier an operation can reach, and
// every pair of co-occurring tiers reporting the earlier one. This Epic
// starts it with usage's tiers 2 to 5; each later operation Epic appends
// its own rows (its texts to the catalogue table, its tiers and pairs,
// in-tier and per-item ordering), so this file stays the one tier table.
//
// Covers SR-1.2 (the text), SR-1.4 (texts and tiers), SR-5.1 (the
// supplied-parameter rule: an empty `owner` is supplied), SR-7.1,
// SR-7.2 (tiers 2 to 5), SR-7.3, SR-7.4 (core texts) and Resolutions 4,
// 5, 6, 8 and 48; PRD CE-23, CE-25, AD-4, AD-5, II-8 and EA-15 (the
// state-directory form) at unit level.
//
//   - TestTopicsErrors_Catalogue: each text equals its exported
//     constant, at its tier, and the tiers run 1 to 9 in report order.
//   - TestTopicsErrors_TierRows: each tier usage reaches, on both forms.
//   - TestTopicsErrors_PairsReportTheEarlierTier: every co-occurring
//     pair among tiers 2 to 5 that usage can produce.
//   - TestTopicsErrors_NoSubmittedTextInErrors: CE-25, with run-time
//     distinctive values.
//
// Tier 2 is the state-directory form over a database that exists but
// cannot be read, as a one-shot CLI call meets it (resolution first,
// cliUsageTE), and serve's open-store form with an injected probe
// reporting down (or no store); serve's real probe wiring is the
// serve tests'. Epic 6b (add) joins: its tier-5 texts compose from
// internal/topickey's label and rule texts, and every text is compared
// through its exported constant or the constructor's frame (the SRD's own
// wording and figures are the testkit pin test's).
//
//   - TestTopicsErrors_TopicKeyErrorMapsEveryRule, TestTopicsErrors_ParameterizedTexts:
//     add's fixed and parameterized texts and tiers.
//   - TestTopicsErrors_AddRows: add's tiers 5, 7 and 9 in one table of
//     refused requests, with the order within each tier and between 5, 7
//     and 9, for admin (fresh owner and a bot) and the bot, on both forms.
//   - TestTopicsErrors_AddBoundUsesTheTopicsStoredKeys, _AddTier2MidCall,
//     _AddPairsReportTheEarlierTier, _AddNoSubmittedTextInErrors.
//
// Epic 7 (get, list, owners) joins with the "Read rows" section at the end:
// TestTopicsErrors_ReadTexts, _ReadCursorExclusivity, _ReadInvalidCursor,
// _ReadCursorBinding and _ReadTierRows, and the catalogue gains the
// invalid-cursor and owner-not-accepted texts.
//
// Helpers use the TE suffix; the fixture, forms and assertTopicErrorTI
// are topics_identity_test.go's.

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// distinctTE is a fresh run-time hex string no fixture or text holds.
func distinctTE(t *testing.T) string {
	t.Helper()
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return hex.EncodeToString(b)
}

// distinctPosterTE is a fresh well-formed poster ID of the JSONL
// instance that names no fixture poster.
func distinctPosterTE(t *testing.T) string {
	t.Helper()
	id, err := ident.PosterID(testkit.JSONLInstance, "U"+strings.ToUpper(distinctTE(t)))
	if err != nil {
		t.Fatalf("premise: the run-time poster ID is not well-formed: %v", err)
	}
	return id
}

// probeDownTE is a database probe reporting down.
func probeDownTE() core.TopicOption {
	return core.WithTopicDatabaseProbe(func(context.Context) bool { return false })
}

// unreadableStateDirTE is a state directory whose connectors.yaml
// configures the JSONL instance and whose database path exists but
// cannot be opened (it is a directory).
func unreadableStateDirTE(t *testing.T, fx *topicFixtureTI) string {
	t.Helper()
	dir := t.TempDir()
	testkit.ConnectorsSingle(fx.h.JSONL.Path).Write(t, dir)
	testkit.VisibilityEmpty().Write(t, dir)
	if err := os.Mkdir(config.DBPath(dir), 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	return dir
}

// cliUsageTE runs usage over dir as a one-shot CLI call does: resolve
// read-only (an unreadable database is tier 2 here, before tier 3), load
// the admin secret, then the state-directory form.
func cliUsageTE(ctx context.Context, dir string, req core.TopicRequest, opts ...core.TopicOption) (core.TopicUsageResult, error) {
	d, err := core.ResolveTopicDeploymentStateDir(ctx, dir)
	if err != nil {
		return core.TopicUsageResult{}, err
	}
	return core.TopicUsageStateDir(ctx, dir, req, append([]core.TopicOption{core.WithTopicDeployment(d.LoadAdminSecret(dir))}, opts...)...)
}

// ---------------------------------------------------------------------------
// Catalogue
// ---------------------------------------------------------------------------

// catalogueTE is the catalogue table: each error with its tier and the
// exported constant its text must equal. Later Epics append their texts.
func catalogueTE() []struct {
	name string
	err  *core.TopicError
	tier core.TopicTier
	text string
} {
	return []struct {
		name string
		err  *core.TopicError
		tier core.TopicTier
		text string
	}{
		{"database unavailable", core.ErrTopicDatabaseUnavailable, core.TopicTierDatabase, availability.ReasonDatabaseUnavailable},
		{"caller identity required", core.ErrTopicCallerIdentityRequired, core.TopicTierIdentity, core.RefusalAcceptedCallerIdentityRequired},
		{"admin caller required", core.ErrTopicAdminCallerRequired, core.TopicTierAdmin, core.RefusalAdminCallerRequired},
		{"owner required", core.ErrTopicOwnerRequired, core.TopicTierAdmin, core.TopicTextOwnerRequired},
		{"owner malformed", core.ErrTopicOwnerMalformed, core.TopicTierValidation, core.TopicTextOwnerMalformed},
		// Add (Epic 6b): the fixed tier-5 texts, composed from internal/topickey's
		// label and rule texts, never copied.
		{"key required", core.ErrTopicKeyRequired, core.TopicTierValidation, core.TopicTextKeyRequired},
		{"key empty", core.ErrTopicKeyEmpty, core.TopicTierValidation, topickey.ParamKey + ": " + topickey.RuleTextEmpty},
		{"key invalid UTF-8", core.ErrTopicKeyInvalidUTF8, core.TopicTierValidation, topickey.ParamKey + ": " + topickey.RuleTextInvalidUTF8},
		{"key control or format", core.ErrTopicKeyControlOrFormat, core.TopicTierValidation, topickey.ParamKey + ": " + topickey.RuleTextControlOrFormat},
		{"values none given", core.ErrTopicValuesNoneGiven, core.TopicTierValidation, core.TopicTextValuesNoneGiven},
		// Get, list and owners (Epic 7): the fixed tier-5 texts.
		{"cursor invalid", core.ErrTopicCursorInvalid, core.TopicTierValidation, core.TopicTextCursorInvalid},
		{"owner not accepted", core.ErrTopicOwnerNotAccepted, core.TopicTierValidation, core.TopicTextOwnerNotAccepted},
	}
}

// TestTopicsErrors_TopicKeyErrorMapsEveryRule: core.TopicKeyError returns the
// one fixed error of each internal/topickey rule, and nothing for a rule that
// does not exist; the exported text constants equal their composition from the
// label and the rule texts; and the value rules' Text is the rule text
// constant, "" for a rule that does not exist.
func TestTopicsErrors_TopicKeyErrorMapsEveryRule(t *testing.T) {
	for _, c := range []struct {
		rule topickey.Rule
		want *core.TopicError
		text string
	}{
		{topickey.RuleEmpty, core.ErrTopicKeyEmpty, core.TopicTextKeyEmpty},
		{topickey.RuleInvalidUTF8, core.ErrTopicKeyInvalidUTF8, core.TopicTextKeyInvalidUTF8},
		{topickey.RuleControlOrFormat, core.ErrTopicKeyControlOrFormat, core.TopicTextKeyControlOrFormat},
	} {
		if got := core.TopicKeyError(c.rule); got != c.want || got.Text() != c.text {
			t.Errorf("TopicKeyError(%v) = %v, want %v with text %q", c.rule, got, c.want, c.text)
		}
	}
	if got := core.TopicKeyError(topickey.Rule(-1)); got != nil {
		t.Errorf("TopicKeyError(an unknown rule) = %v, want nil", got)
	}
	if core.TopicTextKeyEmpty != topickey.ParamKey+": "+topickey.RuleTextEmpty ||
		core.TopicTextKeyInvalidUTF8 != topickey.ParamKey+": "+topickey.RuleTextInvalidUTF8 ||
		core.TopicTextKeyControlOrFormat != topickey.ParamKey+": "+topickey.RuleTextControlOrFormat {
		t.Errorf("a key text is not the label and the rule text of internal/topickey")
	}
	for r, want := range map[core.TopicValueRule]string{
		core.TopicValueEmpty:       core.TopicValueRuleTextEmpty,
		core.TopicValueInvalidUTF8: core.TopicValueRuleTextInvalidUTF8,
		core.TopicValueHasNUL:      core.TopicValueRuleTextHasNUL,
		core.TopicValueRule(0):     "",
		core.TopicValueRule(99):    "",
	} {
		if got := r.Text(); got != want {
			t.Errorf("TopicValueRule(%d).Text() = %q, want %q", r, got, want)
		}
	}
}

// TestTopicsErrors_ParameterizedTexts: each parameterized error is its
// constant frame with the position or the figures in it, at its tier, wrapped
// to ErrTopicRefused, and equal only to an error of the same text: the
// figures are part of the text, so the same call on other figures is not
// the same error. The frames' wording is the testkit pin test's.
func TestTopicsErrors_ParameterizedTexts(t *testing.T) {
	const i, n, limit = testkit.TopicAddFigurePosition, testkit.TopicAddFigureSize, testkit.TopicAddFigureLimit
	rows := []struct {
		name string
		got  *core.TopicError
		tier core.TopicTier
		text string
	}{
		{"value rule, empty", core.TopicValueError(i, core.TopicValueEmpty), core.TopicTierValidation,
			fmt.Sprintf("values[%d]: %s", i, core.TopicValueRuleTextEmpty)},
		{"value rule, invalid UTF-8", core.TopicValueError(i, core.TopicValueInvalidUTF8), core.TopicTierValidation,
			fmt.Sprintf("values[%d]: %s", i, core.TopicValueRuleTextInvalidUTF8)},
		{"value rule, U+0000", core.TopicValueError(i, core.TopicValueHasNUL), core.TopicTierValidation,
			fmt.Sprintf("values[%d]: %s", i, core.TopicValueRuleTextHasNUL)},
		{"per-call limit", core.TopicValuesOverCallLimitError(n), core.TopicTierLimit,
			fmt.Sprintf("values: %d bytes in this call exceeds the %d-byte per-call limit", n, core.TopicPerCallLimit)},
		{"key size", core.TopicKeyTooLargeError(n, limit), core.TopicTierLimit,
			fmt.Sprintf("key: %d bytes exceeds the %d-byte key limit", n, limit)},
		{"value size", core.TopicValueTooLargeError(i, n, limit), core.TopicTierLimit,
			fmt.Sprintf("values[%d]: %d bytes exceeds the %d-byte value limit", i, n, limit)},
		{"embedding bound", core.TopicValueBoundError(i, n), core.TopicTierLimit,
			fmt.Sprintf("values[%d]: %d bytes with the Topic's keys exceeds the %d-byte embedding bound", i, n, core.TopicEmbeddingBound)},
		{"Topic cap", core.TopicCapTopicsError(n, limit), core.TopicTierCap,
			fmt.Sprintf("Topic cap reached: %d of %d Topics; delete or merge Topics to make room", n, limit)},
		{"value cap", core.TopicCapValuesError(n, limit), core.TopicTierCap,
			fmt.Sprintf("value cap reached: %d of %d values", n, limit)},
		{"storage cap", core.TopicCapStorageError(n, limit), core.TopicTierCap,
			fmt.Sprintf("storage cap reached: %d of %d bytes", n, limit)},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if r.got.Error() != r.text || r.got.Text() != r.text || r.got.Tier() != r.tier {
				t.Errorf("got (%d, %q), want (%d, %q)", r.got.Tier(), r.got.Error(), r.tier, r.text)
			}
			if !errors.Is(r.got, core.ErrTopicRefused) || !errors.Is(fmt.Errorf("wrapped: %w", r.got), r.got) {
				t.Errorf("errors.Is: the error does not match ErrTopicRefused, or not itself through wrapping")
			}
			if tier, ok := core.TopicErrorTier(fmt.Errorf("wrapped: %w", r.got)); !ok || tier != r.tier {
				t.Errorf("TopicErrorTier(wrapped) = (%d, %v), want (%d, true)", tier, ok, r.tier)
			}
		})
	}
	// The same constructor on other figures is a different error.
	if errors.Is(core.TopicCapValuesError(n, limit), core.TopicCapValuesError(n+1, limit)) ||
		errors.Is(core.TopicValueError(i, core.TopicValueEmpty), core.TopicValueError(i+1, core.TopicValueEmpty)) {
		t.Errorf("errors of different figures or positions match")
	}
	// Wording shared between tiers does not make tiers equal.
	if errors.Is(core.TopicKeyTooLargeError(n, limit), core.TopicCapTopicsError(n, limit)) {
		t.Errorf("a tier-7 error matches a tier-9 error")
	}
}

// TestTopicsErrors_Catalogue: every text this Epic adds equals its
// exported constant (tier 2 is the availability reason with no suffix;
// the tier-4 non-admin text is core.RefusalAdminCallerRequired), at its
// tier; Error and Text agree; errors.Is matches an entry through
// wrapping and no other entry; every entry unwraps to ErrTopicRefused;
// the texts are distinct; and the nine tiers are consecutive, in report
// order.
func TestTopicsErrors_Catalogue(t *testing.T) {
	if core.TopicTextDatabaseUnavailable != availability.ReasonDatabaseUnavailable {
		t.Errorf("TopicTextDatabaseUnavailable = %q, want the availability reason %q", core.TopicTextDatabaseUnavailable, availability.ReasonDatabaseUnavailable)
	}
	if core.TopicTextAdminCallerRequired != core.RefusalAdminCallerRequired {
		t.Errorf("TopicTextAdminCallerRequired = %q, want RefusalAdminCallerRequired %q", core.TopicTextAdminCallerRequired, core.RefusalAdminCallerRequired)
	}
	rows := catalogueTE()
	texts := map[string]string{}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if r.err.Error() != r.text || r.err.Text() != r.text {
				t.Errorf("Error() = %q, Text() = %q, want %q", r.err.Error(), r.err.Text(), r.text)
			}
			if r.err.Tier() != r.tier {
				t.Errorf("Tier() = %d, want %d", r.err.Tier(), r.tier)
			}
			wrapped := fmt.Errorf("wrapped: %w", r.err)
			if tier, ok := core.TopicErrorTier(wrapped); !ok || tier != r.tier {
				t.Errorf("TopicErrorTier(wrapped) = (%d, %v), want (%d, true)", tier, ok, r.tier)
			}
			if !errors.Is(wrapped, r.err) || !errors.Is(r.err, core.ErrTopicRefused) {
				t.Errorf("errors.Is: wrapped matches the entry %v, the entry matches ErrTopicRefused %v; want both",
					errors.Is(wrapped, r.err), errors.Is(r.err, core.ErrTopicRefused))
			}
			for _, o := range rows {
				if o.name != r.name && errors.Is(r.err, o.err) {
					t.Errorf("errors.Is matches %q against %q", r.name, o.name)
				}
			}
		})
		if prev, dup := texts[r.text]; dup {
			t.Errorf("%q and %q share the text %q", prev, r.name, r.text)
		}
		texts[r.text] = r.name
	}
	if _, ok := core.TopicErrorTier(errors.New(core.TopicTextOwnerMalformed)); ok {
		t.Errorf("TopicErrorTier reports a tier for an error holding no TopicError")
	}
	if _, ok := core.TopicErrorTier(nil); ok {
		t.Errorf("TopicErrorTier reports a tier for nil")
	}

	tiers := []core.TopicTier{
		core.TopicTierParse, core.TopicTierDatabase, core.TopicTierIdentity, core.TopicTierAdmin, core.TopicTierValidation,
		core.TopicTierEmbedder, core.TopicTierLimit, core.TopicTierConflict, core.TopicTierCap,
	}
	for i := 1; i < len(tiers); i++ {
		if tiers[i] != tiers[i-1]+1 {
			t.Errorf("tier %d follows tier %d, want consecutive tiers in report order", tiers[i], tiers[i-1])
		}
	}
	if tiers[0] != 1 {
		t.Errorf("the first tier is %d, want 1", tiers[0])
	}
}

// ---------------------------------------------------------------------------
// Tier rows
// ---------------------------------------------------------------------------

// TestTopicsErrors_TierRows: on both forms of an enforced connector
// deployment, each a single error of its tier:
//
//   - tier 4: a non-admin supplying `owner` gets the same bytes for
//     another bot's identity, an unknown one, the empty string and its
//     own identity, whether that owner has Topics or not;
//   - tier 4: admin with no `owner`;
//   - tier 5: admin with a malformed `owner`, the empty string, exactly
//     the admin secret's value (Resolution 5) and another strong
//     secret;
//   - admin with a well-formed unknown `owner` is no error;
//   - tier 2 after tiers 3 to 5 pass: a usage read that fails.
func TestTopicsErrors_TierRows(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	d := fx.enforcedTI(t)
	ctx := context.Background()
	bot := testkit.TopicUsageBotOne.Owner
	asBot := func(owner string) core.TopicRequest {
		return core.TopicRequest{Caller: core.DeclareCaller(bot), Owner: owner, OwnerSupplied: true}
	}
	asAdmin := func(owner string, supplied bool) core.TopicRequest {
		return core.TopicRequest{Caller: core.DeclareCaller(secrets.admin.Reveal()), Owner: owner, OwnerSupplied: supplied}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	rows := []struct {
		name string
		ctx  context.Context
		req  core.TopicRequest
		want *core.TopicError
	}{
		{"tier 4: a bot names another bot with Topics", ctx, asBot(testkit.TopicUsageBotTwo.Owner), core.ErrTopicAdminCallerRequired},
		{"tier 4: a bot names an owner with no Topics", ctx, asBot(testkit.CallerUnknownPosterID), core.ErrTopicAdminCallerRequired},
		{"tier 4: a bot supplies the empty owner", ctx, asBot(""), core.ErrTopicAdminCallerRequired},
		{"tier 4: a bot names itself", ctx, asBot(bot), core.ErrTopicAdminCallerRequired},
		{"tier 4: admin names no owner", ctx, asAdmin("", false), core.ErrTopicOwnerRequired},
		{"tier 5: admin names a malformed owner", ctx, asAdmin(testkit.CallerMalformedPosterID, true), core.ErrTopicOwnerMalformed},
		{"tier 5: admin supplies the empty owner", ctx, asAdmin("", true), core.ErrTopicOwnerMalformed},
		{"tier 5: admin names the admin secret", ctx, asAdmin(secrets.admin.Reveal(), true), core.ErrTopicOwnerMalformed},
		{"tier 5: admin names another strong secret", ctx, asAdmin(secrets.wrong.Reveal(), true), core.ErrTopicOwnerMalformed},
		{"tier 2: the usage read fails after targeting passes", cancelled, asAdmin(bot, true), core.ErrTopicDatabaseUnavailable},
	}
	for _, f := range topicFormsTI {
		texts := map[core.TopicTier]map[string]bool{}
		for _, r := range rows {
			t.Run(f.name+"/"+r.name, func(t *testing.T) {
				res, err := f.usage(r.ctx, fx, d, r.req)
				assertTopicErrorTI(t, r.name, res, err, r.want, []string{r.req.Owner}, secrets.admin, secrets.wrong)
				if err != nil && r.want == core.ErrTopicAdminCallerRequired {
					if texts[r.want.Tier()] == nil {
						texts[r.want.Tier()] = map[string]bool{}
					}
					texts[r.want.Tier()][err.Error()] = true
				}
			})
		}
		if n := len(texts[core.TopicTierAdmin]); n != 1 {
			t.Errorf("%s: a non-admin's `owner` refusals have %d distinct texts, want 1", f.name, n)
		}

		t.Run(f.name+"/admin names a well-formed unknown owner", func(t *testing.T) {
			for _, owner := range []string{testkit.CallerUnknownPosterID, testkit.CallerUnconfiguredInstancePosterID} {
				res, err := f.usage(ctx, fx, d, asAdmin(owner, true))
				if want := seededWantTI(owner); err != nil || res != want {
					t.Errorf("usage = (%+v, %v), want (%+v, nil)", res, err, want)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Pairs
// ---------------------------------------------------------------------------

// TestTopicsErrors_PairsReportTheEarlierTier: every co-occurring pair
// among tiers 2 to 5 that usage can produce reports the earlier tier:
// 2 over 3, 4 and 5 (serve: the probe down or no store; the CLI: a
// database that exists but cannot be read, found by the read-only
// resolution, or by classification over a deployment resolved earlier);
// 3 over 4 and 5 (an undeclared caller, or a wrong secret, supplying
// `owner`); 4 over 5 (a non-admin supplying a malformed `owner`).
func TestTopicsErrors_PairsReportTheEarlierTier(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	d := fx.enforcedTI(t)
	unreadable := unreadableStateDirTE(t, fx)
	ctx := context.Background()

	undeclared := core.CallerDeclaration{}
	wrong := core.DeclareCaller(secrets.wrong.Reveal())
	bot := core.DeclareCaller(testkit.TopicUsageBotOne.Owner)
	admin := core.DeclareCaller(secrets.admin.Reveal())
	req := func(c core.CallerDeclaration, owner string, supplied bool) core.TopicRequest {
		return core.TopicRequest{Caller: c, Owner: owner, OwnerSupplied: supplied}
	}
	// The later tier each request reaches when the database is up.
	type pairTE struct {
		name string
		req  core.TopicRequest
		// alone is the error with the database up.
		alone *core.TopicError
	}
	withDB := []pairTE{
		{"undeclared caller (tier 3)", req(undeclared, "", false), core.ErrTopicCallerIdentityRequired},
		{"a bot supplying owner (tier 4)", req(bot, testkit.TopicUsageBotTwo.Owner, true), core.ErrTopicAdminCallerRequired},
		{"admin with no owner (tier 4)", req(admin, "", false), core.ErrTopicOwnerRequired},
		{"admin with a malformed owner (tier 5)", req(admin, testkit.CallerMalformedPosterID, true), core.ErrTopicOwnerMalformed},
	}

	// Premise: each request alone gets its own tier.
	for _, f := range topicFormsTI {
		for _, p := range withDB {
			res, err := f.usage(ctx, fx, d, p.req)
			assertTopicErrorTI(t, "premise: "+f.name+"/"+p.name, res, err, p.alone, nil, secrets.admin)
		}
	}

	// Tier 2 over 3, 4 and 5.
	for _, p := range withDB {
		t.Run("tier 2 over "+p.name+"/open store, probe down", func(t *testing.T) {
			res, err := topicFormsTI[0].usage(ctx, fx, d, p.req, probeDownTE())
			assertTopicErrorTI(t, "probe down", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
		t.Run("tier 2 over "+p.name+"/open store, no store", func(t *testing.T) {
			res, err := core.TopicUsage(ctx, nil, p.req, core.WithTopicDeployment(d))
			assertTopicErrorTI(t, "no store", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
		t.Run("tier 2 over "+p.name+"/state directory, unreadable database", func(t *testing.T) {
			res, err := cliUsageTE(ctx, unreadable, p.req)
			assertTopicErrorTI(t, "unreadable database", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
	}
	// Classification over an unreadable database, on a deployment
	// resolved before the database became unreadable: an accepted
	// declaration must be read, so tier 2 comes before tiers 3 and 4.
	for _, p := range []pairTE{
		{"a bot (tier 3 unless accepted)", req(bot, "", false), nil},
		{"a bot supplying owner (tier 4)", req(bot, testkit.TopicUsageBotTwo.Owner, true), nil},
	} {
		t.Run("tier 2 at classification over "+p.name, func(t *testing.T) {
			res, err := core.TopicUsageStateDir(ctx, unreadable, p.req, core.WithTopicDeployment(d))
			assertTopicErrorTI(t, "classification", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
	}

	// Tier 3 over 4 and 5; tier 4 over 5.
	later := []struct {
		name string
		req  core.TopicRequest
		want *core.TopicError
	}{
		{"tier 3 over 4: undeclared caller supplying owner", req(undeclared, testkit.TopicUsageBotTwo.Owner, true), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 4: wrong secret supplying owner", req(wrong, testkit.TopicUsageBotTwo.Owner, true), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: undeclared caller supplying a malformed owner", req(undeclared, testkit.CallerMalformedPosterID, true), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: wrong secret supplying the empty owner", req(wrong, "", true), core.ErrTopicCallerIdentityRequired},
		{"tier 4 over 5: a bot supplying a malformed owner", req(bot, testkit.CallerMalformedPosterID, true), core.ErrTopicAdminCallerRequired},
		{"tier 4 over 5: a bot supplying the empty owner", req(bot, "", true), core.ErrTopicAdminCallerRequired},
	}
	for _, f := range topicFormsTI {
		for _, r := range later {
			t.Run(f.name+"/"+r.name, func(t *testing.T) {
				res, err := f.usage(ctx, fx, d, r.req)
				assertTopicErrorTI(t, r.name, res, err, r.want, []string{r.req.Owner}, secrets.admin, secrets.wrong)
			})
		}
	}
}

// ---------------------------------------------------------------------------
// CE-25: no submitted text
// ---------------------------------------------------------------------------

// TestTopicsErrors_NoSubmittedTextInErrors: with run-time distinctive
// values for `owner`, `intent` and the declaration, no error at tiers 2
// to 5, on either form, contains any of them, nor any secret.
func TestTopicsErrors_NoSubmittedTextInErrors(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	d := fx.enforcedTI(t)
	ctx := context.Background()

	declared := distinctPosterTE(t)   // an unknown poster's declaration
	wellFormed := distinctPosterTE(t) // a well-formed owner
	malformed := distinctTE(t)        // a malformed owner
	intent := distinctTE(t)
	submitted := []string{declared, wellFormed, malformed, intent}
	r := func(c core.CallerDeclaration, owner string) core.TopicRequest {
		return core.TopicRequest{Caller: c, Owner: owner, OwnerSupplied: true, Intent: intent, IntentSupplied: true}
	}
	admin := core.DeclareCaller(secrets.admin.Reveal())
	rows := []struct {
		name string
		req  core.TopicRequest
		opts []core.TopicOption
		want *core.TopicError
	}{
		{"tier 2", r(core.DeclareCaller(declared), wellFormed), []core.TopicOption{probeDownTE()}, core.ErrTopicDatabaseUnavailable},
		{"tier 3, unknown poster", r(core.DeclareCaller(declared), wellFormed), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 3, wrong secret", r(core.DeclareCaller(secrets.wrong.Reveal()), malformed), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 4, a bot supplying owner", r(core.DeclareCaller(testkit.TopicUsageBotOne.Owner), wellFormed), nil, core.ErrTopicAdminCallerRequired},
		{"tier 4, admin with no owner", core.TopicRequest{Caller: admin, Intent: intent, IntentSupplied: true}, nil, core.ErrTopicOwnerRequired},
		{"tier 5, admin with a malformed owner", r(admin, malformed), nil, core.ErrTopicOwnerMalformed},
		{"tier 5, admin naming the admin secret", r(admin, secrets.admin.Reveal()), nil, core.ErrTopicOwnerMalformed},
	}
	for _, f := range topicFormsTI {
		for _, row := range rows {
			t.Run(f.name+"/"+row.name, func(t *testing.T) {
				res, err := f.usage(ctx, fx, d, row.req, row.opts...)
				assertTopicErrorTI(t, row.name, res, err, row.want, submitted, secrets.admin, secrets.wrong)
			})
		}
	}
}

// ---------------------------------------------------------------------------
// Add (Epic 6b)
// ---------------------------------------------------------------------------

// addRowTE is one refused add, as a change to a valid base add (the
// placeholder key and one valid value) and the one error it must get.
// A row runs on both forms as three actors, which must get the same text
// (admin parity): admin for a fresh owner, admin for a bot, and the bot
// as owner. An adminOnly row sets `owner` itself and runs as the two admin
// actors.
type addRowTE struct {
	name      string
	mod       func(r *core.TopicAddRequest)
	opts      []core.TopicOption
	adminOnly bool
	want      *core.TopicError
}

func modKeyTE(key string) func(*core.TopicAddRequest) {
	return func(r *core.TopicAddRequest) { r.Key, r.KeySupplied = key, true }
}

func modItemsTE(items ...[]byte) func(*core.TopicAddRequest) {
	return func(r *core.TopicAddRequest) { r.Values = testkit.CoreTopicValues(items...) }
}

func modAllTE(ms ...func(*core.TopicAddRequest)) func(*core.TopicAddRequest) {
	return func(r *core.TopicAddRequest) {
		for _, m := range ms {
			m(r)
		}
	}
}

// keyRuleErrTE is the tier-5 error of a key refusal's rule text.
func keyRuleErrTE(t *testing.T, rule string) *core.TopicError {
	t.Helper()
	switch rule {
	case testkit.TopicKeyRuleEmpty:
		return core.ErrTopicKeyEmpty
	case testkit.TopicKeyRuleInvalidUTF8:
		return core.ErrTopicKeyInvalidUTF8
	case testkit.TopicKeyRuleControlOrFormat:
		return core.ErrTopicKeyControlOrFormat
	}
	t.Fatalf("unknown key rule text %q", rule)
	return nil
}

// capsZeroTE is the Topic, value and storage caps at zero, the key and value
// size caps at their defaults: any write the call makes breaches all three
// tier-9 caps and none of tier 7's.
func capsZeroTE() testkit.TopicsCaps {
	return testkit.TopicsConfigDefaults().
		With(testkit.TopicsConfigKeyMaxTopics, 0).
		With(testkit.TopicsConfigKeyMaxValues, 0).
		With(testkit.TopicsConfigKeyMaxStorageBytes, 0)
}

// addRowsTE are the refused adds a call can get from one request, in tier
// order: tier 5 (the rules and the order of key, values and owner), tier 7
// (the per-call limit, the key, then values by position) and tier 9 (Topic,
// value, storage), and the order between each tier and the next.
func addRowsTE(t *testing.T) []addRowTE {
	t.Helper()
	var rows []addRowTE
	add := func(r addRowTE) { rows = append(rows, r) }
	defaults := testkit.TopicsConfigDefaults()
	short, long := testkit.TopicKeyAccented, testkit.TopicKeyAccentedDecomposed
	invalidKey := testkit.TopicKeyRefusedInvalidUTF8[0]
	badValue := testkit.TopicAddValueRefusals()[0]

	// Tier 5: the key, in the pipeline's order.
	add(addRowTE{name: "tier 5: key not supplied", want: core.ErrTopicKeyRequired,
		mod: func(r *core.TopicAddRequest) { r.Key, r.KeySupplied = "", false }})
	for _, set := range [][]testkit.TopicKeyRefusal{testkit.TopicKeyRefusedEmpty, testkit.TopicKeyRefusedInvalidUTF8, testkit.TopicKeyRefusedControlOrFormat} {
		for _, c := range set {
			add(addRowTE{name: "tier 5: key " + c.Name, mod: modKeyTE(c.Input), want: keyRuleErrTE(t, c.Rule)})
		}
	}
	// Tier 5: the values.
	add(addRowTE{name: "tier 5: values absent", want: core.ErrTopicValuesNoneGiven,
		mod: func(r *core.TopicAddRequest) { r.Values = nil }})
	add(addRowTE{name: "tier 5: values an empty list", want: core.ErrTopicValuesNoneGiven, mod: modItemsTE()})
	for _, c := range testkit.TopicAddValueRefusals() {
		add(addRowTE{name: "tier 5: values " + c.Name, mod: modItemsTE(c.Items...), want: core.TopicValueError(c.Pos, c.Rule)})
	}
	// Tier 5: the documented order, key before values before owner.
	add(addRowTE{name: "tier 5: key before values (invalid key, invalid value)", want: core.ErrTopicKeyInvalidUTF8,
		mod: modAllTE(modKeyTE(invalidKey.Input), modItemsTE(badValue.Items...))})
	add(addRowTE{name: "tier 5: key before values (no key, no values)", want: core.ErrTopicKeyRequired,
		mod: func(r *core.TopicAddRequest) { r.Key, r.KeySupplied, r.Values = "", false, nil }})
	malformedOwner := func(r *core.TopicAddRequest) { r.Owner, r.OwnerSupplied = testkit.CallerMalformedPosterID, true }
	add(addRowTE{name: "tier 5: owner alone", adminOnly: true, want: core.ErrTopicOwnerMalformed, mod: malformedOwner})
	add(addRowTE{name: "tier 5: values before owner (invalid value, malformed owner)", adminOnly: true,
		want: core.TopicValueError(badValue.Pos, badValue.Rule), mod: modAllTE(modItemsTE(badValue.Items...), malformedOwner)})
	add(addRowTE{name: "tier 5: values before owner (no values, malformed owner)", adminOnly: true, want: core.ErrTopicValuesNoneGiven,
		mod: modAllTE(modItemsTE(), malformedOwner)})
	add(addRowTE{name: "tier 5: key before owner (invalid key, malformed owner)", adminOnly: true, want: core.ErrTopicKeyInvalidUTF8,
		mod: modAllTE(modKeyTE(invalidKey.Input), malformedOwner)})

	// Tier 7: the per-call limit, duplicates counted, with the true total.
	lim := testkit.TopicAddCallLimitCases()
	oneOver := lim.OverByOne
	add(addRowTE{name: "tier 7: one byte over the per-call limit, duplicates counted", mod: modItemsTE(oneOver...),
		want: core.TopicValuesOverCallLimitError(lim.OverByOneTotal)})
	add(addRowTE{name: "tier 7: several times the per-call limit reports the true total", mod: modItemsTE(lim.FarOver...),
		want: core.TopicValuesOverCallLimitError(lim.FarOverTotal)})
	// Tier 5 outranks tier 7 wherever the invalid item sits.
	add(addRowTE{name: "tier 5 over 7: an empty item past the limit is reported at its position",
		mod:  modItemsTE(append(slices.Clone(oneOver), []byte{})...),
		want: core.TopicValueError(int64(len(oneOver)), core.TopicValueEmpty)})
	add(addRowTE{name: "tier 5 over 7: an invalid item before the items past the limit",
		mod:  modItemsTE(append([][]byte{{}}, oneOver...)...),
		want: core.TopicValueError(0, core.TopicValueEmpty)})
	// Tier 7: the key, only for a Topic the add creates; the in-tier order.
	keyCap := defaults.With(testkit.TopicsConfigKeyMaxKeyBytes, int64(len(short)))
	add(addRowTE{name: "tier 7: a created key over the key cap", mod: modKeyTE(long), opts: []core.TopicOption{capOptTO(keyCap)},
		want: core.TopicKeyTooLargeError(int64(len(long)), int64(len(short)))})
	add(addRowTE{name: "tier 7: the per-call limit before the key", mod: modAllTE(modKeyTE(long), modItemsTE(oneOver...)), opts: []core.TopicOption{capOptTO(keyCap)},
		want: core.TopicValuesOverCallLimitError(lim.OverByOneTotal)})
	// Tier 7: values, by position; the size cap before the bound.
	small := 2 * testkit.TopicStoreValueMinSize
	valueCap := keyCap.With(testkit.TopicsConfigKeyMaxValueBytes, int64(small))
	fit0, over1, over3 := testkit.TopicAddValueOfSize(0, small), testkit.TopicAddValueOfSize(1, small+1), testkit.TopicAddValueOfSize(3, small+2)
	add(addRowTE{name: "tier 7: the key before the values", mod: modAllTE(modKeyTE(long), modItemsTE(over1)), opts: []core.TopicOption{capOptTO(valueCap)},
		want: core.TopicKeyTooLargeError(int64(len(long)), int64(len(short)))})
	add(addRowTE{name: "tier 7: the lowest position of two oversized values", mod: modItemsTE(fit0, over1, fit0, over3),
		opts: []core.TopicOption{capOptTO(valueCap)}, want: core.TopicValueTooLargeError(1, int64(small+1), int64(small))})
	add(addRowTE{name: "tier 7: an oversized value is reported at its first position", mod: modItemsTE(fit0, over1, over1),
		opts: []core.TopicOption{capOptTO(valueCap)}, want: core.TopicValueTooLargeError(1, int64(small+1), int64(small))})
	boundCaps, sc := testkit.TopicAddCreatedBound()
	atSize, pastSize := testkit.TopicAddValueOfSize(0, sc.OverSize), testkit.TopicAddValueOfSize(1, sc.OverSize+1)
	boundErr := func(pos int64) *core.TopicError { return core.TopicValueBoundError(pos, sc.OverBound) }
	sizeErr := core.TopicValueTooLargeError
	add(addRowTE{name: "tier 7: a value over the bound only", mod: modAllTE(modKeyTE(sc.Key), modItemsTE(atSize)),
		opts: []core.TopicOption{capOptTO(boundCaps)}, want: boundErr(0)})
	add(addRowTE{name: "tier 7: the size cap before the bound for one value", mod: modAllTE(modKeyTE(sc.Key), modItemsTE(pastSize)),
		opts: []core.TopicOption{capOptTO(boundCaps)}, want: sizeErr(0, int64(sc.OverSize+1), int64(sc.OverSize))})
	add(addRowTE{name: "tier 7: values by position, a bound breach before a size breach", mod: modAllTE(modKeyTE(sc.Key), modItemsTE(atSize, pastSize)),
		opts: []core.TopicOption{capOptTO(boundCaps)}, want: boundErr(0)})
	add(addRowTE{name: "tier 7: values by position, a size breach before a bound breach", mod: modAllTE(modKeyTE(sc.Key), modItemsTE(pastSize, atSize)),
		opts: []core.TopicOption{capOptTO(boundCaps)}, want: sizeErr(0, int64(sc.OverSize+1), int64(sc.OverSize))})

	// Tier 9: the Topic cap, then the value cap, then the storage cap.
	zero := capsZeroTE()
	add(addRowTE{name: "tier 9: the Topic cap first", opts: []core.TopicOption{capOptTO(zero)}, want: core.TopicCapTopicsError(0, 0)})
	add(addRowTE{name: "tier 9: the value cap before the storage cap",
		opts: []core.TopicOption{capOptTO(zero.With(testkit.TopicsConfigKeyMaxTopics, defaults.MaxTopics))}, want: core.TopicCapValuesError(0, 0)})
	add(addRowTE{name: "tier 9: the storage cap",
		opts: []core.TopicOption{capOptTO(zero.With(testkit.TopicsConfigKeyMaxTopics, defaults.MaxTopics).With(testkit.TopicsConfigKeyMaxValues, defaults.MaxValues))},
		want: core.TopicCapStorageError(0, 0)})
	// Tier 7 outranks tier 9, and tier 5 outranks both.
	add(addRowTE{name: "tier 7 over 9: a created key over the key cap, the Topic cap breached", mod: modKeyTE(long),
		opts: []core.TopicOption{capOptTO(keyCap.With(testkit.TopicsConfigKeyMaxTopics, 0))}, want: core.TopicKeyTooLargeError(int64(len(long)), int64(len(short)))})
	add(addRowTE{name: "tier 7 over 9: an oversized value, the Topic cap breached", mod: modItemsTE(over1),
		opts: []core.TopicOption{capOptTO(valueCap.With(testkit.TopicsConfigKeyMaxTopics, 0).With(testkit.TopicsConfigKeyMaxKeyBytes, defaults.MaxKeyBytes))},
		want: core.TopicValueTooLargeError(0, int64(small+1), int64(small))})
	add(addRowTE{name: "tier 7 over 9: the per-call limit, every cap breached", mod: modItemsTE(oneOver...),
		opts: []core.TopicOption{capOptTO(zero)}, want: core.TopicValuesOverCallLimitError(lim.OverByOneTotal)})
	add(addRowTE{name: "tier 5 over 9: an invalid value, every cap breached", mod: modItemsTE(badValue.Items...),
		opts: []core.TopicOption{capOptTO(zero)}, want: core.TopicValueError(badValue.Pos, badValue.Rule)})
	add(addRowTE{name: "tier 5 over 9: an invalid key, every cap breached", mod: modKeyTE(invalidKey.Input),
		opts: []core.TopicOption{capOptTO(zero)}, want: core.ErrTopicKeyInvalidUTF8})
	return rows
}

// TestTopicsErrors_AddRows: every refused add of addRowsTE gets exactly its
// error, at its tier, with no result and no change (usage as before), on
// both forms and for each actor: admin for a fresh owner, admin for a bot,
// and the bot itself, whose text is the same (admin parity).
func TestTopicsErrors_AddRows(t *testing.T) {
	e := newAddEnvTO(t)
	rows := addRowsTE(t)
	admin := core.DeclareCaller(e.fx.secrets.admin.Reveal())
	bot := testkit.TopicUsageBotOne.Owner
	type actor struct {
		name   string
		caller core.CallerDeclaration
		owner  func(t *testing.T) string // "" for the bot's own
	}
	actors := []actor{
		{"admin for a fresh owner", admin, distinctPosterTE},
		{"admin for a bot", admin, func(*testing.T) string { return bot }},
		{"the bot as owner", core.DeclareCaller(bot), nil},
	}
	for _, f := range addFormsTO {
		for _, r := range rows {
			for _, a := range actors {
				if r.adminOnly && a.owner == nil {
					continue
				}
				t.Run(f.name+"/"+r.name+"/"+a.name, func(t *testing.T) {
					req := testkit.CoreTopicAddRequest(a.caller, testkit.TopicKeyPlaceholder, []byte(testkit.TopicAddValueFirst))
					owner := bot
					if a.owner != nil {
						owner = a.owner(t)
						req.Owner, req.OwnerSupplied = owner, true
					}
					if r.mod != nil {
						r.mod(&req)
					}
					before := e.usageTO(t, owner)
					res, err := f.add(context.Background(), e.fx, e.d, req, r.opts...)
					assertAddErrorTO(t, r.name, res, err, r.want, nil, e.fx.secrets.admin, e.fx.secrets.wrong)
					if after := e.usageTO(t, owner); after != before {
						t.Errorf("usage %+v after the refusal, want %+v unchanged", after, before)
					}
				})
			}
		}
	}
}

// TestTopicsErrors_AddBoundUsesTheTopicsStoredKeys: for a Topic that
// exists, the bound's key size is the Topic's stored key size, whichever
// fold-equal key the add used: a value that fits the bound with the stored
// (shorter) key is accepted through the longer spelling, one byte more is
// refused with the size computed from core's constants.
func TestTopicsErrors_AddBoundUsesTheTopicsStoredKeys(t *testing.T) {
	e := newAddEnvTO(t)
	short, long := testkit.TopicKeyAccented, testkit.TopicKeyAccentedDecomposed
	if len(long) <= len(short) {
		t.Fatalf("premise: the decomposed spelling is not longer than the stored one")
	}
	fit := core.TopicEmbeddingBound - len(short) - core.TopicEmbeddingOverhead
	caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValueBytes, int64(fit+1))
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.okTO(t, "create", f, owner, short, [][]byte{addValueTO(0)}, capOptTO(caps))
			e.refuseTO(t, "one byte over the bound with the stored key", f, owner, long,
				[][]byte{testkit.TopicAddValueOfSize(1, fit+1)},
				core.TopicValueBoundError(0, int64(fit+1+len(short)+core.TopicEmbeddingOverhead)), capOptTO(caps))
			res := e.okTO(t, "exactly the bound through the longer key", f, owner, long, [][]byte{testkit.TopicAddValueOfSize(2, fit)}, capOptTO(caps))
			if res.Created || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded}) {
				t.Errorf("result %+v, want the value added to the existing Topic", res)
			}
		})
	}
}

// TestTopicsErrors_AddTier2MidCall: with the write lock held by another
// connection and the call's context past, the add fails with exactly the
// database-unavailable error, on both forms, and nothing is visible (the
// context deadline stands in for waiting out store.BusyTimeout, which only
// bounds how long the store would wait).
func TestTopicsErrors_AddTier2MidCall(t *testing.T) {
	for _, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e := newAddEnvTO(t)
			owner := distinctPosterTE(t)
			testkit.HoldStoreWriteLock(t, e.fx.h.StateDir)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			before := e.usageTO(t, owner)
			res, err := f.add(ctx, e.fx, e.d, e.adminReqTO(owner, testkit.TopicKeyPlaceholder, []byte(testkit.TopicAddValueFirst)))
			assertAddErrorTO(t, "write lock held", res, err, core.ErrTopicDatabaseUnavailable, []string{owner}, e.fx.secrets.admin)
			if after := e.usageTO(t, owner); after != before {
				t.Errorf("usage %+v after the failed add, want %+v unchanged", after, before)
			}
		})
	}
}

// TestTopicsErrors_AddPairsReportTheEarlierTier: every co-occurring pair of
// tiers 2, 3, 4, 5, 7 and 9 that add can produce reports the earlier tier
// (the pairs among tiers 5, 7 and 9 are rows of TestTopicsErrors_AddRows):
// tier 2 over every other (serve: the probe down or no store; the CLI: a
// database that exists but cannot be read), tier 3 over 4, 5, 7 and 9,
// tier 4 over 5, 7 and 9.
func TestTopicsErrors_AddPairsReportTheEarlierTier(t *testing.T) {
	e := newAddEnvTO(t)
	unreadable := unreadableStateDirTE(t, e.fx)
	ctx := context.Background()
	secrets := e.fx.secrets
	zero := capOptTO(capsZeroTE())
	undeclared := core.CallerDeclaration{}
	wrong := core.DeclareCaller(secrets.wrong.Reveal())
	bot := core.DeclareCaller(testkit.TopicUsageBotOne.Owner)
	admin := core.DeclareCaller(secrets.admin.Reveal())
	otherBot := testkit.TopicUsageBotTwo.Owner
	badValue := testkit.TopicAddValueRefusals()[0]
	callLimit := testkit.TopicAddCallLimitCases()
	overLimit := callLimit.OverByOne
	valid := []byte(testkit.TopicAddValueFirst)

	req := func(c core.CallerDeclaration, owner string, supplied bool, items ...[]byte) core.TopicAddRequest {
		r := testkit.CoreTopicAddRequest(c, testkit.TopicKeyPlaceholder, items...)
		r.Owner, r.OwnerSupplied = owner, supplied
		return r
	}
	type pair struct {
		name string
		req  core.TopicAddRequest
		opts []core.TopicOption
		want *core.TopicError
	}
	// The error each request gets alone, when the database is up.
	alone := []pair{
		{"tier 3: an undeclared caller", req(undeclared, "", false, valid), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 4: a bot supplying owner", req(bot, otherBot, true, valid), nil, core.ErrTopicAdminCallerRequired},
		{"tier 4: admin with no owner", req(admin, "", false, valid), nil, core.ErrTopicOwnerRequired},
		{"tier 5: an invalid value", req(admin, otherBot, true, badValue.Items...), nil, core.TopicValueError(badValue.Pos, badValue.Rule)},
		{"tier 7: over the per-call limit", req(admin, otherBot, true, overLimit...), nil, core.TopicValuesOverCallLimitError(callLimit.OverByOneTotal)},
		{"tier 9: the caps", req(admin, otherBot, true, valid), []core.TopicOption{zero}, core.TopicCapTopicsError(0, 0)},
	}
	for _, f := range addFormsTO {
		for _, p := range alone {
			t.Run("premise: "+f.name+"/"+p.name, func(t *testing.T) {
				res, err := f.add(ctx, e.fx, e.d, p.req, p.opts...)
				assertAddErrorTO(t, p.name, res, err, p.want, nil, secrets.admin, secrets.wrong)
			})
		}
	}

	// Tier 2 over every other.
	for _, p := range alone {
		t.Run("tier 2 over "+p.name+"/open store, probe down", func(t *testing.T) {
			res, err := addFormsTO[0].add(ctx, e.fx, e.d, p.req, append([]core.TopicOption{probeDownTE()}, p.opts...)...)
			assertAddErrorTO(t, "probe down", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
		t.Run("tier 2 over "+p.name+"/open store, no store", func(t *testing.T) {
			res, err := core.TopicAdd(ctx, nil, p.req, append([]core.TopicOption{core.WithTopicDeployment(e.d)}, p.opts...)...)
			assertAddErrorTO(t, "no store", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
		t.Run("tier 2 over "+p.name+"/state directory, unreadable database", func(t *testing.T) {
			res, err := cliAddTO(ctx, unreadable, p.req, p.opts...)
			assertAddErrorTO(t, "unreadable database", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
	}
	// Classification over an unreadable database, on a deployment resolved
	// before it became unreadable: an accepted declaration must be read.
	for _, p := range []pair{
		{"a bot (tier 3 unless accepted)", req(bot, "", false, valid), nil, nil},
		alone[1],
	} {
		t.Run("tier 2 at classification over "+p.name, func(t *testing.T) {
			res, err := core.TopicAddStateDir(ctx, unreadable, p.req, core.WithTopicDeployment(e.d))
			assertAddErrorTO(t, "classification", res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		})
	}

	// Tier 3 over 4, 5, 7 and 9; tier 4 over 5, 7 and 9.
	later := []pair{
		{"tier 3 over 4: undeclared supplying owner", req(undeclared, otherBot, true, valid), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: wrong secret with an invalid value", req(wrong, "", false, badValue.Items...), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: undeclared with a malformed owner", req(undeclared, testkit.CallerMalformedPosterID, true, valid), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 7: undeclared over the per-call limit", req(undeclared, "", false, overLimit...), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 9: wrong secret with every cap breached", req(wrong, "", false, valid), []core.TopicOption{zero}, core.ErrTopicCallerIdentityRequired},
		{"tier 4 over 5: a bot supplying owner, an invalid value", req(bot, otherBot, true, badValue.Items...), nil, core.ErrTopicAdminCallerRequired},
		{"tier 4 over 5: a bot supplying a malformed owner", req(bot, testkit.CallerMalformedPosterID, true, valid), nil, core.ErrTopicAdminCallerRequired},
		{"tier 4 over 7: a bot supplying owner, over the per-call limit", req(bot, otherBot, true, overLimit...), nil, core.ErrTopicAdminCallerRequired},
		{"tier 4 over 9: a bot supplying owner, every cap breached", req(bot, otherBot, true, valid), []core.TopicOption{zero}, core.ErrTopicAdminCallerRequired},
		{"tier 4 over 5: admin with no owner, an invalid value", req(admin, "", false, badValue.Items...), nil, core.ErrTopicOwnerRequired},
		{"tier 4 over 7: admin with no owner, over the per-call limit", req(admin, "", false, overLimit...), nil, core.ErrTopicOwnerRequired},
		{"tier 4 over 9: admin with no owner, every cap breached", req(admin, "", false, valid), []core.TopicOption{zero}, core.ErrTopicOwnerRequired},
	}
	for _, f := range addFormsTO {
		for _, p := range later {
			t.Run(f.name+"/"+p.name, func(t *testing.T) {
				res, err := f.add(ctx, e.fx, e.d, p.req, p.opts...)
				assertAddErrorTO(t, p.name, res, err, p.want, []string{p.req.Owner}, secrets.admin, secrets.wrong)
			})
		}
	}
}

// TestTopicsErrors_AddNoSubmittedTextInErrors: with run-time distinctive
// values for the key, the values, `owner`, `intent` and the declaration, no
// add error of any tier (3, 4, 5, 7, 9; tier 2 by the probe) contains any of
// them, nor any secret. The values are built to trip each tier with the
// distinctive text inside.
func TestTopicsErrors_AddNoSubmittedTextInErrors(t *testing.T) {
	e := newAddEnvTO(t)
	secrets := e.fx.secrets
	ctx := context.Background()
	key, value, intent := distinctTE(t), distinctTE(t), distinctTE(t)
	declared, wellFormed, malformed := distinctPosterTE(t), distinctPosterTE(t), distinctTE(t)
	submitted := []string{key, value, intent, declared, wellFormed, malformed}
	admin := core.DeclareCaller(secrets.admin.Reveal())
	mk := func(c core.CallerDeclaration, owner string, items ...[]byte) core.TopicAddRequest {
		r := testkit.CoreTopicAddRequest(c, key, items...)
		r.Owner, r.OwnerSupplied, r.Intent, r.IntentSupplied = owner, true, intent, true
		return r
	}
	good := []byte(value)
	// An item holding the value text that is invalid, one that is too large for
	// the caps, and a list whose total is over the per-call limit.
	invalid := []byte(value + "\x00")
	large := testkit.TopicAddLongerText(value)
	overLimit, overLimitTotal := testkit.TopicAddOverLimitOfText(value)
	tight := capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValueBytes, int64(len(value))).With(testkit.TopicsConfigKeyMaxKeyBytes, int64(len(key)-1)))
	keyCap := capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxKeyBytes, int64(len(key)-1)))
	sizeCap := capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValueBytes, int64(len(value))))
	rows := []struct {
		name string
		req  core.TopicAddRequest
		opts []core.TopicOption
		want *core.TopicError
	}{
		{"tier 2", mk(admin, wellFormed, good), []core.TopicOption{probeDownTE()}, core.ErrTopicDatabaseUnavailable},
		{"tier 3, unknown poster", mk(core.DeclareCaller(declared), wellFormed, good), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 4, a bot supplying owner", mk(core.DeclareCaller(testkit.TopicUsageBotOne.Owner), wellFormed, good), nil, core.ErrTopicAdminCallerRequired},
		{"tier 5, an invalid value", mk(admin, wellFormed, good, invalid), nil, core.TopicValueError(1, core.TopicValueHasNUL)},
		{"tier 5, a malformed owner", mk(admin, malformed, good), nil, core.ErrTopicOwnerMalformed},
		{"tier 5, an invalid key", func() core.TopicAddRequest {
			r := mk(admin, wellFormed, good)
			r.Key += "\x00"
			return r
		}(), nil, core.ErrTopicKeyControlOrFormat},
		{"tier 7, the per-call limit", mk(admin, wellFormed, overLimit...), nil, core.TopicValuesOverCallLimitError(overLimitTotal)},
		{"tier 7, the key cap", mk(admin, wellFormed, good), []core.TopicOption{keyCap}, core.TopicKeyTooLargeError(int64(len(key)), int64(len(key)-1))},
		{"tier 7, the value cap", mk(admin, wellFormed, large), []core.TopicOption{sizeCap}, core.TopicValueTooLargeError(0, int64(len(large)), int64(len(value)))},
		{"tier 7, the key before the value", mk(admin, wellFormed, large), []core.TopicOption{tight}, core.TopicKeyTooLargeError(int64(len(key)), int64(len(key)-1))},
		{"tier 9, the caps", mk(admin, wellFormed, good), []core.TopicOption{capOptTO(capsZeroTE())}, core.TopicCapTopicsError(0, 0)},
	}
	for _, f := range addFormsTO {
		for _, row := range rows {
			t.Run(f.name+"/"+row.name, func(t *testing.T) {
				res, err := f.add(ctx, e.fx, e.d, row.req, row.opts...)
				assertAddErrorTO(t, row.name, res, err, row.want, submitted, secrets.admin, secrets.wrong)
			})
		}
	}
}

// ---------------------------------------------------------------------------
// Read rows (Epic 7: get, list and owners)
//
//   - TestTopicsErrors_ReadCursorExclusivity: a cursor with fresh-query
//     parameters beside it names them, in documented order, whatever the
//     cursor and whatever the parameters' values.
//   - TestTopicsErrors_ReadInvalidCursor: every unusable cursor is the one
//     invalid-cursor text, for an owner and for admin.
//   - TestTopicsErrors_ReadCursorBinding: a cursor works only for the caller
//     it was issued to; a non-admin meeting an admin cursor, or owners, is
//     refused as a non-admin.
//   - TestTopicsErrors_ReadTierRows: tiers 2 to 5 and the order within and
//     between them, on both forms.
// ---------------------------------------------------------------------------

// readCallTE is one read call: who makes it and each parameter supplied (nil
// is not supplied).
type readCallTE struct {
	caller             core.CallerDeclaration
	key, owner, intent *string
	cursor             *string
	k, maxTotal        *int64
	opts               []core.TopicOption
}

func i64TE(n int64) *int64 { return &n }

// readFormTE is a core form of the three reads.
type readFormTE struct {
	name     string
	stateDir bool
}

var readFormsTE = []readFormTE{{"open store", false}, {"state directory", true}}

var readOpNamesTE = []string{"get", "list", "owners"}

// run makes the read op of r on form f.
func (f readFormTE) run(e *readEnvTO, op string, r readCallTE) (any, error) {
	ctx := context.Background()
	common := core.TopicRequest{Caller: r.caller}
	if r.owner != nil {
		common.Owner, common.OwnerSupplied = *r.owner, true
	}
	if r.intent != nil {
		common.Intent, common.IntentSupplied = *r.intent, true
	}
	var pg core.TopicPageParams
	if r.k != nil {
		pg.K, pg.KSupplied = *r.k, true
	}
	if r.maxTotal != nil {
		pg.MaxTotal, pg.MaxTotalSupplied = *r.maxTotal, true
	}
	if r.cursor != nil {
		pg.Cursor, pg.CursorSupplied = *r.cursor, true
	}
	opts := append([]core.TopicOption{core.WithTopicDeployment(e.d)}, r.opts...)
	switch op {
	case "get":
		req := core.TopicGetRequest{TopicRequest: common, TopicPageParams: pg}
		if r.key != nil {
			req.Key, req.KeySupplied = *r.key, true
		}
		if f.stateDir {
			return core.TopicGetStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicGet(ctx, e.fx.h.Store, req, opts...)
	case "list":
		req := core.TopicListRequest{TopicRequest: common, TopicPageParams: pg}
		if f.stateDir {
			return core.TopicListStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicList(ctx, e.fx.h.Store, req, opts...)
	default:
		req := core.TopicOwnersRequest{TopicRequest: common, TopicPageParams: pg}
		if f.stateDir {
			return core.TopicOwnersStateDir(ctx, e.fx.h.StateDir, req, opts...)
		}
		return core.TopicOwners(ctx, e.fx.h.Store, req, opts...)
	}
}

// submittedTE is every submitted string of r, for the no-echo check.
func (r readCallTE) submittedTE() []string {
	var out []string
	for _, p := range []*string{r.key, r.owner, r.intent, r.cursor} {
		if p != nil {
			out = append(out, *p)
		}
	}
	return out
}

// assertReadRefusedTE: the call is refused with exactly want (same error,
// same text, same tier), returns no result, and echoes nothing submitted and
// no secret.
func assertReadRefusedTE(t *testing.T, what string, res any, err error, want *core.TopicError, submitted []string, secrets ...testkit.TestSecret) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error (result %+v), want %q", what, res, want.Error())
		return
	}
	if !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %q, want exactly %q", what, err.Error(), want.Error())
	}
	if tier, ok := core.TopicErrorTier(err); !ok || tier != want.Tier() {
		t.Errorf("%s: tier (%d, %v), want %d", what, tier, ok, want.Tier())
	}
	if !reflect.ValueOf(res).IsZero() {
		t.Errorf("%s: a refused call returned %+v", what, res)
	}
	for _, s := range submitted {
		if s != "" && strings.Contains(err.Error(), s) {
			t.Errorf("%s: the error text echoes a submitted value", what)
		}
	}
	testkit.AssertNoSecrets(t, what+" error", []byte(err.Error()), secrets...)
}

// ownerOfTE is the bot whose Topics op's cursors are minted over (mintTO).
func ownerOfTE(e *readEnvTO, op string) string {
	if op == "get" {
		return e.getOwner
	}
	return e.listOwner
}

// otherOwnerOfTE is the bot that does not hold op's minted cursor.
func otherOwnerOfTE(e *readEnvTO, op string) string {
	if op == "get" {
		return e.listOwner
	}
	return e.getOwner
}

// callerTE is who's declaration for op: the bot the cursors of op belong to,
// the other bot, admin, a well-formed poster that is no accepted caller, or
// a wrong secret.
func callerTE(t *testing.T, e *readEnvTO, who, op string) core.CallerDeclaration {
	t.Helper()
	switch who {
	case "bot":
		return core.DeclareCaller(ownerOfTE(e, op))
	case "other bot":
		return core.DeclareCaller(otherOwnerOfTE(e, op))
	case "admin":
		return core.DeclareCaller(e.fx.secrets.admin.Reveal())
	case "unaccepted":
		return core.DeclareCaller(distinctPosterTE(t))
	case "wrong secret":
		return core.DeclareCaller(e.fx.secrets.wrong.Reveal())
	}
	t.Fatalf("premise: no caller %q", who)
	return core.CallerDeclaration{}
}

func inOpsTE(ops []string, op string) bool { return ops == nil || slices.Contains(ops, op) }

func topicTagOfTE(op string) string { return "topic_" + op }

// mintedTE is a cursor of op as minted over e: for admin (the marker, and the
// target for get and list) or bound to the owner. The owners cursor is
// always admin's.
func mintedTE(t *testing.T, e *readEnvTO, op string, admin bool) string {
	t.Helper()
	return mintTO(t, e, op, readCallerTO{admin: admin}, true)
}

// freshValueTE is the value supplied for the fresh-query parameter name: out
// of range where it has a range, to show a cursor call does not check it.
func freshValueTE(t *testing.T, e *readEnvTO, name string, r *readCallTE) {
	t.Helper()
	switch name {
	case "key":
		r.key = ptrTO(testkit.TopicKeyPlaceholder)
	case "k":
		r.k = i64TE(0)
	case "max_total":
		r.maxTotal = i64TE(0)
	case "owner":
		r.owner = ptrTO(e.getOwner)
	case "intent":
		r.intent = ptrTO(distinctTE(t))
	}
}

// freshParamsTE are op's fresh-query parameters in documented order.
func freshParamsTE(op string) []string {
	if op == "get" {
		return core.TopicGetFreshParams()
	}
	return core.TopicListFreshParams()
}

// TestTopicsErrors_ReadCursorExclusivity: a cursor call that also supplies
// fresh-query parameters is refused naming exactly those supplied (empty
// strings and out-of-range numbers included, not otherwise checked), in
// documented order, for the bot (no `owner`, which is its own tier-4 row) and
// for admin; a malformed or unusable cursor is not looked at.
func TestTopicsErrors_ReadCursorExclusivity(t *testing.T) {
	e := newReadEnvTO(t)
	for _, f := range readFormsTE {
		for _, op := range readOpNamesTE {
			for _, who := range []string{"bot", "admin"} {
				if who == "bot" && op == "owners" {
					continue
				}
				var subsets [][]string
				var supplied []string
				for _, n := range freshParamsTE(op) {
					if who == "bot" && n == "owner" {
						continue
					}
					subsets = append(subsets, []string{n})
					supplied = append(supplied, n)
				}
				subsets = append(subsets, supplied)
				for _, names := range subsets {
					for _, cur := range []string{"valid", "malformed", "empty"} {
						t.Run(f.name+"/"+op+"/"+who+"/"+strings.Join(names, "+")+"/"+cur+" cursor", func(t *testing.T) {
							r := readCallTE{caller: callerTE(t, e, who, op)}
							switch cur {
							case "valid":
								r.cursor = ptrTO(mintedTE(t, e, op, who == "admin"))
							case "malformed":
								r.cursor = ptrTO("not*valid*base64!")
							default:
								r.cursor = ptrTO("")
							}
							for _, n := range names {
								freshValueTE(t, e, n, &r)
							}
							res, err := f.run(e, op, r)
							assertReadRefusedTE(t, "cursor with "+strings.Join(names, ", "), res, err, core.TopicCursorExclusiveError(names), r.submittedTE(), e.fx.secrets.admin, e.fx.secrets.wrong)
						})
					}
				}
				// Empty strings are supplied: they are named, not skipped.
				t.Run(f.name+"/"+op+"/"+who+"/empty strings", func(t *testing.T) {
					r := readCallTE{caller: callerTE(t, e, who, op), cursor: ptrTO(mintedTE(t, e, op, who == "admin")), intent: new(string)}
					names := []string{"intent"}
					if who == "admin" {
						r.owner = new(string)
						names = []string{"owner", "intent"}
					}
					if op == "get" {
						r.key = new(string)
						names = append([]string{"key"}, names...)
					}
					res, err := f.run(e, op, r)
					assertReadRefusedTE(t, "cursor with empty strings", res, err, core.TopicCursorExclusiveError(names), r.submittedTE(), e.fx.secrets.admin, e.fx.secrets.wrong)
				})
			}
		}
	}
}

// invalidCauseTE is one way a cursor is unusable for a call: tok mints it for
// op as presented by an owner or by admin.
type invalidCauseTE struct {
	name string
	tok  func(t *testing.T, e *readEnvTO, op string, admin bool) string
}

func invalidCausesTE() []invalidCauseTE {
	mutated := func(mutate func(f topicCursorFields)) func(*testing.T, *readEnvTO, string, bool) string {
		return func(t *testing.T, _ *readEnvTO, op string, _ bool) string {
			return topicCursorMinters()[topicTagOfTE(op)](t, mutate)
		}
	}
	fixed := func(tok string) func(*testing.T, *readEnvTO, string, bool) string {
		return func(*testing.T, *readEnvTO, string, bool) string { return tok }
	}
	// otherOp is a Topic operation other than op.
	otherOp := func(op string) string {
		if op == "get" {
			return "list"
		}
		return "get"
	}
	return []invalidCauseTE{
		{"empty", fixed("")},
		{"not base64", fixed("not*valid*base64!")},
		{"wrong version", fixed(base64.RawURLEncoding.EncodeToString(append([]byte{0x02}, `{"Delivered":0}`...)))},
		{"version byte only", fixed(base64.RawURLEncoding.EncodeToString([]byte{0x01}))},
		{"k below 1", mutated(func(f topicCursorFields) { *f.k = 0 })},
		{"k above the largest", mutated(func(f topicCursorFields) { *f.k = core.MaxK + 1 })},
		{"delivered above max_total", mutated(func(f topicCursorFields) { *f.delivered = *f.maxTotal + 1 })},
		{"admin marker with a malformed target", mutated(func(f topicCursorFields) { *f.binding = core.TopicCursorBinding{Admin: true, Target: "no-separator"} })},
		{"owner binding naming no owner", mutated(func(f topicCursorFields) { *f.binding = core.TopicCursorBinding{} })},
		{"untagged", func(t *testing.T, _ *readEnvTO, op string, _ bool) string {
			return topicCursorSampleTokens(t)[topicTagOfTE(op)+"_untagged"]
		}},
		{"unowned tag", func(t *testing.T, _ *readEnvTO, op string, _ bool) string {
			return topicCursorSampleTokens(t)[topicTagOfTE(op)+"_unowned"]
		}},
		{"another operation's Topic tag", func(t *testing.T, e *readEnvTO, op string, admin bool) string {
			return mintedTE(t, e, otherOp(op), admin)
		}},
		{"a message cursor", func(t *testing.T, _ *readEnvTO, _ string, _ bool) string {
			tok, err := core.EncodeCursor(samplePayload())
			if err != nil {
				t.Fatal(err)
			}
			return tok
		}},
		{"a poster cursor", func(t *testing.T, _ *readEnvTO, _ string, _ bool) string {
			tok, err := core.EncodePosterListCursor(&core.PosterListCursor{K: 1, MaxTotal: 2, After: distinctTE(t)})
			if err != nil {
				t.Fatal(err)
			}
			return tok
		}},
		{"another bot's cursor, or a bot-issued cursor presented by admin", func(t *testing.T, e *readEnvTO, op string, admin bool) string {
			return mintedTE(t, e, op, false)
		}},
	}
}

// TestTopicsErrors_ReadInvalidCursor: every unusable cursor, presented by an
// owner or by admin, on both forms, is the one invalid-cursor error, with no
// result, never the missing-owner refusal for admin. The presenting owner
// holds the Topics of every cause that names one; for the cause that is
// another bot's cursor, the presenter is that other bot.
func TestTopicsErrors_ReadInvalidCursor(t *testing.T) {
	e := newReadEnvTO(t)
	for _, f := range readFormsTE {
		for _, op := range readOpNamesTE {
			for _, who := range []string{"bot", "admin"} {
				if who == "bot" && op == "owners" {
					continue
				}
				for _, c := range invalidCausesTE() {
					if op == "owners" && strings.HasPrefix(c.name, "another bot's") {
						continue // owners cursors are admin's alone: no bot-issued one exists
					}
					t.Run(f.name+"/"+op+"/"+who+"/"+c.name, func(t *testing.T) {
						presenter := who
						if who == "bot" && strings.HasPrefix(c.name, "another bot's") {
							presenter = "other bot"
						}
						r := readCallTE{caller: callerTE(t, e, presenter, op), cursor: ptrTO(c.tok(t, e, op, who == "admin"))}
						res, err := f.run(e, op, r)
						assertReadRefusedTE(t, c.name, res, err, core.ErrTopicCursorInvalid, r.submittedTE(), e.fx.secrets.admin, e.fx.secrets.wrong)
					})
				}
			}
		}
	}
}

// bindRowTE is one binding row of a cursor call: the presenter, the cursor
// (nil: none) and extra parameters, and the error it gets (nil: accepted).
type bindRowTE struct {
	name   string
	ops    []string
	who    string
	cursor func(t *testing.T, e *readEnvTO, op string) string
	extra  func(t *testing.T, e *readEnvTO, r *readCallTE)
	want   *core.TopicError
}

func bindRowsTE() []bindRowTE {
	own := func(t *testing.T, e *readEnvTO, op string) string { return mintedTE(t, e, op, false) }
	admin := func(t *testing.T, e *readEnvTO, op string) string { return mintedTE(t, e, op, true) }
	rows := []bindRowTE{
		{"a bot continues its own cursor", []string{"get", "list"}, "bot", own, nil, nil},
		{"admin continues an admin cursor", nil, "admin", admin, nil, nil},
		{"a bot presents the other bot's cursor", []string{"get", "list"}, "other bot", own, nil, core.ErrTopicCursorInvalid},
		{"admin presents a bot-issued cursor", []string{"get", "list"}, "admin", own, nil, core.ErrTopicCursorInvalid},
		{"a bot presents a malformed admin-marked cursor", []string{"get", "list"}, "bot", func(t *testing.T, _ *readEnvTO, op string) string {
			return topicCursorMinters()[topicTagOfTE(op)](t, func(f topicCursorFields) {
				*f.binding = core.TopicCursorBinding{Admin: true, Target: "no-separator"}
			})
		}, nil, core.ErrTopicCursorInvalid},
		{"a bot calls owners with no cursor", []string{"owners"}, "bot", nil, nil, core.ErrTopicAdminCallerRequired},
		{"a bot calls owners with an owners cursor", []string{"owners"}, "bot", admin, nil, core.ErrTopicAdminCallerRequired},
		{"a bot calls owners with a malformed cursor", []string{"owners"}, "bot", func(*testing.T, *readEnvTO, string) string { return "not*valid*base64!" }, nil, core.ErrTopicAdminCallerRequired},
	}
	// A bot meeting a well-formed admin cursor of any Topic tag, whichever
	// operation it calls and whatever else it supplies, is not admin.
	for _, tag := range readOpNamesTE {
		cur := func(t *testing.T, e *readEnvTO, _ string) string { return mintedTE(t, e, tag, true) }
		rows = append(rows,
			bindRowTE{"a bot presents an admin " + tag + " cursor", []string{"get", "list"}, "bot", cur, nil, core.ErrTopicAdminCallerRequired},
			bindRowTE{"a bot presents an admin " + tag + " cursor beside fresh parameters", []string{"get", "list"}, "bot", cur,
				func(t *testing.T, e *readEnvTO, r *readCallTE) {
					for _, n := range freshParamsTE("get") {
						freshValueTE(t, e, n, r)
					}
				}, core.ErrTopicAdminCallerRequired})
	}
	return rows
}

// TestTopicsErrors_ReadCursorBinding: a cursor works only for the caller it
// was issued to. An owner's must carry the presenter's identity; admin's must
// carry the marker. Another bot's cursor, or a bot-issued one at admin, is the
// invalid-cursor text byte for byte; a non-admin with a well-formed admin
// cursor of any Topic tag (before exclusivity), or calling owners, is refused
// as a non-admin; a malformed admin-marked cursor is just unusable.
func TestTopicsErrors_ReadCursorBinding(t *testing.T) {
	e := newReadEnvTO(t)
	for _, f := range readFormsTE {
		for _, row := range bindRowsTE() {
			for _, op := range readOpNamesTE {
				if !inOpsTE(row.ops, op) {
					continue
				}
				t.Run(f.name+"/"+op+"/"+row.name, func(t *testing.T) {
					r := readCallTE{caller: callerTE(t, e, row.who, op)}
					if row.cursor != nil {
						r.cursor = ptrTO(row.cursor(t, e, op))
					}
					if row.extra != nil {
						row.extra(t, e, &r)
					}
					res, err := f.run(e, op, r)
					if row.want == nil {
						if err != nil {
							t.Fatalf("refused: %v", err)
						}
						return
					}
					assertReadRefusedTE(t, row.name, res, err, row.want, r.submittedTE(), e.fx.secrets.admin, e.fx.secrets.wrong)
				})
			}
		}
	}
}

// tierRowTE is one fresh call and the one error it gets, on each form.
type tierRowTE struct {
	name string
	ops  []string // nil: all three
	who  string
	mod  func(t *testing.T, e *readEnvTO, r *readCallTE)
	// want is the error for op.
	want func(op string) *core.TopicError
}

func sameTE(err *core.TopicError) func(string) *core.TopicError {
	return func(string) *core.TopicError { return err }
}

func tierRowsTE() []tierRowTE {
	badKey := map[string]string{
		"empty": "", "invalid UTF-8": string([]byte{0xff}), "a control character": string(rune(7)),
	}
	badKeyErr := map[string]*core.TopicError{
		"empty": core.ErrTopicKeyEmpty, "invalid UTF-8": core.ErrTopicKeyInvalidUTF8, "a control character": core.ErrTopicKeyControlOrFormat,
	}
	badNumbers := func(r *readCallTE) { r.k, r.maxTotal = i64TE(0), i64TE(0) }
	rows := []tierRowTE{
		// Tier 2 before every other tier.
		{"database down, an unaccepted caller supplying owner and a bad k", nil, "unaccepted",
			func(t *testing.T, e *readEnvTO, r *readCallTE) {
				r.owner = ptrTO(e.getOwner)
				r.k = i64TE(0)
				r.opts = []core.TopicOption{probeDownTE()}
			},
			sameTE(core.ErrTopicDatabaseUnavailable)},
		{"database down, admin naming no owner", nil, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) {
				r.owner = nil
				r.opts = []core.TopicOption{probeDownTE()}
			},
			sameTE(core.ErrTopicDatabaseUnavailable)},
		{"database down, a bot calling owners", []string{"owners"}, "bot",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.opts = []core.TopicOption{probeDownTE()} },
			sameTE(core.ErrTopicDatabaseUnavailable)},
		// Tier 3 before tier 4 and 5.
		{"unaccepted poster supplying owner and a bad k", nil, "unaccepted",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(e.getOwner); r.k = i64TE(0) }, sameTE(core.ErrTopicCallerIdentityRequired)},
		{"wrong secret supplying owner", nil, "wrong secret",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(e.getOwner) }, sameTE(core.ErrTopicCallerIdentityRequired)},
		{"unaccepted poster calling owners", []string{"owners"}, "unaccepted", nil, sameTE(core.ErrTopicCallerIdentityRequired)},
		{"unaccepted poster with an admin cursor", nil, "unaccepted",
			func(t *testing.T, e *readEnvTO, r *readCallTE) {
				r.cursor = ptrTO(mintedTE(t, e, "owners", true))
			}, sameTE(core.ErrTopicCallerIdentityRequired)},
		// Tier 4 before tier 5, and its own rows.
		{"a bot supplying its own identity as owner, with a bad k", nil, "bot",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(e.getOwner); r.k = i64TE(0) }, nil},
		{"a bot supplying another owner, with a bad k", nil, "bot",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(e.listOwner); r.k = i64TE(0) }, nil},
		{"a bot supplying an empty owner", nil, "bot", func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = new(string) }, nil},
		{"a bot calling owners with a bad k", []string{"owners"}, "bot", func(t *testing.T, e *readEnvTO, r *readCallTE) { r.k = i64TE(0) }, nil},
		{"admin naming no owner, with no key and bad numbers", []string{"get", "list"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.key, r.owner = nil, nil; badNumbers(r) }, sameTE(core.ErrTopicOwnerRequired)},
		{"admin naming no owner calling owners, with a bad k", []string{"owners"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.k = i64TE(0) }, sameTE(core.TopicKTooSmallError(0))},
		// Tier 5 in documented order: key, k, max_total, owner.
		{"get with no key, a bad k and a malformed owner", []string{"get"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) {
				r.key, r.k, r.owner = nil, i64TE(0), ptrTO(distinctTE(t))
			}, sameTE(core.ErrTopicKeyRequired)},
		{"get with no key as a bot", []string{"get"}, "bot", func(t *testing.T, e *readEnvTO, r *readCallTE) { r.key = nil; badNumbers(r) }, sameTE(core.ErrTopicKeyRequired)},
		{"k below 1 beside a bad budget and a malformed owner", []string{"get", "list"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(distinctTE(t)); badNumbers(r) }, sameTE(core.TopicKTooSmallError(0))},
		{"k negative", nil, "admin", func(t *testing.T, e *readEnvTO, r *readCallTE) { r.k = i64TE(-testkit.TopicAddFigureSize) }, sameTE(core.TopicKTooSmallError(-testkit.TopicAddFigureSize))},
		{"k above the largest", nil, "admin", func(t *testing.T, e *readEnvTO, r *readCallTE) { r.k = i64TE(core.MaxK + 1) }, sameTE(core.TopicKTooLargeError(core.MaxK + 1))},
		{"max_total below 1 with a valid k", nil, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.k, r.maxTotal = i64TE(core.MaxK), i64TE(0) }, sameTE(core.TopicMaxTotalTooSmallError(0))},
		{"max_total negative", []string{"get", "list"}, "bot",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.maxTotal = i64TE(-testkit.TopicAddFigureSize) }, sameTE(core.TopicMaxTotalTooSmallError(-testkit.TopicAddFigureSize))},
		{"malformed owner (no separator)", []string{"get", "list"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(distinctTE(t)) }, sameTE(core.ErrTopicOwnerMalformed)},
		{"empty owner", []string{"get", "list"}, "admin", func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = new(string) }, sameTE(core.ErrTopicOwnerMalformed)},
		{"owners with a well-formed owner", []string{"owners"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(e.getOwner) }, sameTE(core.ErrTopicOwnerNotAccepted)},
		{"owners with a malformed owner", []string{"owners"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(distinctTE(t)) }, sameTE(core.ErrTopicOwnerNotAccepted)},
		{"owners with an owner and a bad k", []string{"owners"}, "admin",
			func(t *testing.T, e *readEnvTO, r *readCallTE) { r.owner = ptrTO(e.getOwner); r.k = i64TE(0) }, sameTE(core.TopicKTooSmallError(0))},
	}
	// Tier 4 rows' wants (a non-admin supplying owner or calling owners).
	for i := range rows {
		if rows[i].want == nil {
			rows[i].want = sameTE(core.ErrTopicAdminCallerRequired)
		}
	}
	for _, name := range []string{"empty", "invalid UTF-8", "a control character"} {
		k := badKey[name]
		rows = append(rows,
			tierRowTE{"get with a key that is " + name, []string{"get"}, "bot",
				func(t *testing.T, e *readEnvTO, r *readCallTE) { r.key = ptrTO(k) }, sameTE(badKeyErr[name])},
			tierRowTE{"get with a key that is " + name + " beside a bad k", []string{"get"}, "admin",
				func(t *testing.T, e *readEnvTO, r *readCallTE) { r.key, r.k = ptrTO(k), i64TE(0) }, sameTE(badKeyErr[name])})
	}
	return rows
}

// TestTopicsErrors_ReadTierRows: each tier a fresh read reaches, and the
// earlier tier winning a pair, on both forms, with the error exact and no
// submitted text, cursor or secret in it. Tier 2 comes before identity; 3
// before 4; 4 before 5; within 5 the order is key, k, max_total, owner.
func TestTopicsErrors_ReadTierRows(t *testing.T) {
	e := newReadEnvTO(t)
	for _, f := range readFormsTE {
		for _, row := range tierRowsTE() {
			for _, op := range readOpNamesTE {
				if !inOpsTE(row.ops, op) {
					continue
				}
				t.Run(f.name+"/"+op+"/"+row.name, func(t *testing.T) {
					r := readCallTE{caller: callerTE(t, e, row.who, op)}
					if op == "get" {
						r.key = ptrTO(testkit.TopicKeyPlaceholder) // a mod that tests the key replaces or drops it
					}
					if row.who == "admin" && op != "owners" {
						r.owner = ptrTO(e.getOwner) // a mod that tests the owner replaces or drops it
					}
					if row.mod != nil {
						row.mod(t, e, &r)
					}
					res, err := f.run(e, op, r)
					assertReadRefusedTE(t, row.name, res, err, row.want(op), r.submittedTE(), e.fx.secrets.admin, e.fx.secrets.wrong)
				})
			}
		}
	}
}

// TestTopicsErrors_ReadTexts: the texts the paging checks add, each at tier
// 5 and equal to its frame with the call's own figures; the same call on
// other figures is not the same error.
func TestTopicsErrors_ReadTexts(t *testing.T) {
	const n = testkit.TopicAddFigureSize
	rows := []struct {
		name string
		got  *core.TopicError
		text string
	}{
		{"k below 1", core.TopicKTooSmallError(n), fmt.Sprintf("k: must be >= 1 (got %d)", n)},
		{"k above the largest", core.TopicKTooLargeError(n), fmt.Sprintf("k: must be <= %d (got %d)", core.MaxK, n)},
		{"max_total below 1", core.TopicMaxTotalTooSmallError(n), fmt.Sprintf("max_total: must be >= 1 (got %d)", n)},
		{"cursor exclusive, one name", core.TopicCursorExclusiveError([]string{"k"}), "cursor is exclusive with fresh-query parameters; remove: k"},
		{"cursor exclusive, names joined in order", core.TopicCursorExclusiveError([]string{"key", "k", "owner"}), "cursor is exclusive with fresh-query parameters; remove: key, k, owner"},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if r.got.Error() != r.text || r.got.Text() != r.text || r.got.Tier() != core.TopicTierValidation {
				t.Errorf("got (%d, %q), want (%d, %q)", r.got.Tier(), r.got.Error(), core.TopicTierValidation, r.text)
			}
			if !errors.Is(r.got, core.ErrTopicRefused) {
				t.Errorf("the error does not match ErrTopicRefused")
			}
		})
	}
	if errors.Is(core.TopicKTooSmallError(n), core.TopicKTooSmallError(n+1)) ||
		errors.Is(core.TopicCursorExclusiveError([]string{"k"}), core.TopicCursorExclusiveError([]string{"max_total"})) {
		t.Errorf("errors of different figures or names match")
	}
}

// ---------------------------------------------------------------------------
// Remove and delete (Epic 8)
//
// The two operations share one request shape here (rmReqTE) so a row states
// its change once and runs against remove, delete or both. Tier 5 is key,
// values (remove only), owner, intent; tier 7 is the per-call limit and
// nothing else (no size cap, no bound); no tier 9 exists for either.
// ---------------------------------------------------------------------------

// rmReqTE is one remove or delete call: the common parameters and, for
// remove, the values. A nil values slice with valuesAbsent set is `values`
// not given at all.
type rmReqTE struct {
	caller                 core.CallerDeclaration
	key                    string
	keySupplied            bool
	items                  [][]byte
	valuesAbsent           bool
	owner                  string
	ownerSupplied          bool
	intent                 string
	intentSupplied         bool
	removeOnly, deleteOnly bool
}

// run calls remove or delete (op "remove" or "delete") on form f and returns
// the result and the error.
func (r rmReqTE) run(ctx context.Context, op string, f rmFormTO, e *addEnvTO, opts ...core.TopicOption) (any, error) {
	if op == "remove" {
		req := testkit.CoreTopicRemoveRequest(r.caller, r.key, r.items...)
		req.KeySupplied = r.keySupplied
		if r.valuesAbsent {
			req.Values = nil
		}
		req.Owner, req.OwnerSupplied, req.Intent, req.IntentSupplied = r.owner, r.ownerSupplied, r.intent, r.intentSupplied
		return f.remove(ctx, e.fx, e.d, req, opts...)
	}
	req := testkit.CoreTopicDeleteRequest(r.caller, r.key)
	req.KeySupplied = r.keySupplied
	req.Owner, req.OwnerSupplied, req.Intent, req.IntentSupplied = r.owner, r.ownerSupplied, r.intent, r.intentSupplied
	return f.del(ctx, e.fx, e.d, req, opts...)
}

// opsTE are the operations a request runs against.
func (r rmReqTE) opsTE() []string {
	switch {
	case r.removeOnly:
		return []string{"remove"}
	case r.deleteOnly:
		return []string{"delete"}
	}
	return []string{"remove", "delete"}
}

// assertRmRefusedTE checks a refused remove or delete: err is exactly want
// (text and tier), the result is the zero result, and the text holds none of
// submitted nor any of secrets.
func assertRmRefusedTE(t *testing.T, what string, res any, err error, want *core.TopicError, submitted []string, secrets ...testkit.TestSecret) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error (result %+v), want %q", what, res, want.Error())
		return
	}
	if !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %q, want exactly %q", what, err.Error(), want.Error())
	}
	if tier, ok := core.TopicErrorTier(err); !ok || tier != want.Tier() {
		t.Errorf("%s: tier (%d, %v), want %d", what, tier, ok, want.Tier())
	}
	if !reflect.ValueOf(res).IsZero() {
		t.Errorf("%s: a refused call returned %+v", what, res)
	}
	for _, s := range submitted {
		if s != "" && strings.Contains(err.Error(), s) {
			t.Errorf("%s: the error text echoes a submitted value", what)
		}
	}
	testkit.AssertNoSecrets(t, what+" error", []byte(err.Error()), secrets...)
}

// rmRowTE is one refused call as a change to a valid base call (the
// placeholder key and one valid value), for the operations the change names.
type rmRowTE struct {
	name      string
	mod       func(r *rmReqTE)
	removeOnl bool
	deleteOnl bool
	adminOnly bool
	want      *core.TopicError
}

// rmRowsTE are the refused calls the shared tiers can produce: tier 5's key
// rules, values (remove), owner and the order between them, and tier 7's
// per-call limit (remove) with tier 5 outranking it.
func rmRowsTE(t *testing.T) []rmRowTE {
	t.Helper()
	var rows []rmRowTE
	add := func(r rmRowTE) { rows = append(rows, r) }
	setKey := func(key string) func(*rmReqTE) {
		return func(r *rmReqTE) { r.key, r.keySupplied = key, true }
	}
	setItems := func(items ...[]byte) func(*rmReqTE) {
		return func(r *rmReqTE) { r.items, r.valuesAbsent = items, false }
	}
	both := func(ms ...func(*rmReqTE)) func(*rmReqTE) {
		return func(r *rmReqTE) {
			for _, m := range ms {
				m(r)
			}
		}
	}
	malformedOwner := func(r *rmReqTE) { r.owner, r.ownerSupplied = testkit.CallerMalformedPosterID, true }
	invalidKey := testkit.TopicKeyRefusedInvalidUTF8[0]
	badValue := testkit.TopicAddValueRefusals()[0]
	lim := testkit.TopicAddCallLimitCases()

	add(rmRowTE{name: "tier 5: key not supplied", want: core.ErrTopicKeyRequired, mod: func(r *rmReqTE) { r.key, r.keySupplied = "", false }})
	for _, set := range [][]testkit.TopicKeyRefusal{testkit.TopicKeyRefusedEmpty, testkit.TopicKeyRefusedInvalidUTF8, testkit.TopicKeyRefusedControlOrFormat} {
		for _, c := range set {
			add(rmRowTE{name: "tier 5: key " + c.Name, mod: setKey(c.Input), want: keyRuleErrTE(t, c.Rule)})
		}
	}
	add(rmRowTE{name: "tier 5: values absent", removeOnl: true, want: core.ErrTopicValuesNoneGiven, mod: func(r *rmReqTE) { r.items, r.valuesAbsent = nil, true }})
	add(rmRowTE{name: "tier 5: values an empty list", removeOnl: true, want: core.ErrTopicValuesNoneGiven, mod: setItems()})
	for _, c := range testkit.TopicAddValueRefusals() {
		add(rmRowTE{name: "tier 5: values " + c.Name, removeOnl: true, mod: setItems(c.Items...), want: core.TopicValueError(c.Pos, c.Rule)})
	}
	add(rmRowTE{name: "tier 5: key before values (invalid key, invalid value)", removeOnl: true, want: core.ErrTopicKeyInvalidUTF8,
		mod: both(setKey(invalidKey.Input), setItems(badValue.Items...))})
	add(rmRowTE{name: "tier 5: key before values (no key, no values)", removeOnl: true, want: core.ErrTopicKeyRequired,
		mod: func(r *rmReqTE) { r.key, r.keySupplied, r.items, r.valuesAbsent = "", false, nil, true }})
	add(rmRowTE{name: "tier 5: owner alone", adminOnly: true, want: core.ErrTopicOwnerMalformed, mod: malformedOwner})
	add(rmRowTE{name: "tier 5: key before owner (invalid key, malformed owner)", adminOnly: true, want: core.ErrTopicKeyInvalidUTF8,
		mod: both(setKey(invalidKey.Input), malformedOwner)})
	add(rmRowTE{name: "tier 5: values before owner (invalid value, malformed owner)", removeOnl: true, adminOnly: true,
		want: core.TopicValueError(badValue.Pos, badValue.Rule), mod: both(setItems(badValue.Items...), malformedOwner)})
	add(rmRowTE{name: "tier 5: values before owner (no values, malformed owner)", removeOnl: true, adminOnly: true,
		want: core.ErrTopicValuesNoneGiven, mod: both(setItems(), malformedOwner)})

	add(rmRowTE{name: "tier 7: one byte over the per-call limit, duplicates counted", removeOnl: true, mod: setItems(lim.OverByOne...),
		want: core.TopicValuesOverCallLimitError(lim.OverByOneTotal)})
	add(rmRowTE{name: "tier 7: several times the limit reports the true total", removeOnl: true, mod: setItems(lim.FarOver...),
		want: core.TopicValuesOverCallLimitError(lim.FarOverTotal)})
	add(rmRowTE{name: "tier 5 over 7: an empty item past the limit is reported at its position", removeOnl: true,
		mod:  setItems(append(slices.Clone(lim.OverByOne), []byte{})...),
		want: core.TopicValueError(int64(len(lim.OverByOne)), core.TopicValueEmpty)})
	add(rmRowTE{name: "tier 5 over 7: an invalid key, over the limit", removeOnl: true, mod: both(setKey(invalidKey.Input), setItems(lim.OverByOne...)),
		want: core.ErrTopicKeyInvalidUTF8})
	return rows
}

// TestTopicsErrors_RemoveAndDeleteRows: every refused call of rmRowsTE gets
// exactly its error, at its tier, with no result and no change (usage as
// before) on both forms and for each actor: admin for a fresh owner, admin
// for a bot, and the bot itself, whose text is the same.
func TestTopicsErrors_RemoveAndDeleteRows(t *testing.T) {
	e := newAddEnvTO(t)
	rows := rmRowsTE(t)
	admin := core.DeclareCaller(e.fx.secrets.admin.Reveal())
	bot := testkit.TopicUsageBotOne.Owner
	type actor struct {
		name   string
		caller core.CallerDeclaration
		owner  func(t *testing.T) string // nil for the bot's own
	}
	actors := []actor{
		{"admin for a fresh owner", admin, distinctPosterTE},
		{"admin for a bot", admin, func(*testing.T) string { return bot }},
		{"the bot as owner", core.DeclareCaller(bot), nil},
	}
	for _, f := range rmFormsTO {
		for _, row := range rows {
			for _, op := range []string{"remove", "delete"} {
				if (row.removeOnl && op != "remove") || (row.deleteOnl && op != "delete") {
					continue
				}
				for _, a := range actors {
					if row.adminOnly && a.owner == nil {
						continue
					}
					t.Run(f.name+"/"+op+"/"+row.name+"/"+a.name, func(t *testing.T) {
						r := rmReqTE{caller: a.caller, key: testkit.TopicKeyPlaceholder, keySupplied: true, items: [][]byte{[]byte(testkit.TopicAddValueFirst)}}
						owner := bot
						if a.owner != nil {
							owner = a.owner(t)
							r.owner, r.ownerSupplied = owner, true
						}
						row.mod(&r)
						before := e.usageTO(t, owner)
						res, err := r.run(context.Background(), op, f, e)
						assertRmRefusedTE(t, row.name, res, err, row.want, nil, e.fx.secrets.admin, e.fx.secrets.wrong)
						if after := e.usageTO(t, owner); after != before {
							t.Errorf("usage %+v after the refusal, want %+v unchanged", after, before)
						}
					})
				}
			}
		}
	}
}

// TestTopicsErrors_RemoveAndDeleteTier2MidCall: with the write lock held by
// another connection and the call's context past, remove and delete of an
// existing Topic fail with exactly the database-unavailable error on both
// forms, and nothing is visible.
func TestTopicsErrors_RemoveAndDeleteTier2MidCall(t *testing.T) {
	for _, f := range rmFormsTO {
		for _, op := range []string{"remove", "delete"} {
			t.Run(f.name+"/"+op, func(t *testing.T) {
				e := newAddEnvTO(t)
				owner, key := distinctPosterTE(t), testkit.TopicKeyPlaceholder
				first, second := []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond)
				e.rmSeedTO(t, owner, key, first, second)
				want := e.usageTO(t, owner)
				testkit.HoldStoreWriteLock(t, e.fx.h.StateDir)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				r := rmReqTE{caller: core.DeclareCaller(e.fx.secrets.admin.Reveal()), key: key, keySupplied: true, items: [][]byte{first}, owner: owner, ownerSupplied: true}
				res, err := r.run(ctx, op, f, e)
				assertRmRefusedTE(t, "write lock held", res, err, core.ErrTopicDatabaseUnavailable, []string{owner}, e.fx.secrets.admin)
				if after := e.usageTO(t, owner); after != want {
					t.Errorf("usage %+v after the failed call, want %+v unchanged", after, want)
				}
			})
		}
	}
}

// TestTopicsErrors_RemoveAndDeletePairsReportTheEarlierTier: every
// co-occurring pair of tiers 2, 3, 4, 5 and 7 these operations can produce
// reports the earlier tier (the pairs among 5 and 7 are rows of
// TestTopicsErrors_RemoveAndDeleteRows): tier 2 over every other (serve: the
// probe down or no store; the CLI: a database that exists but cannot be read),
// tier 3 over 4, 5 and 7, tier 4 over 5 and 7.
func TestTopicsErrors_RemoveAndDeletePairsReportTheEarlierTier(t *testing.T) {
	e := newAddEnvTO(t)
	unreadable := unreadableStateDirTE(t, e.fx)
	ctx := context.Background()
	secrets := e.fx.secrets
	undeclared := core.CallerDeclaration{}
	wrong := core.DeclareCaller(secrets.wrong.Reveal())
	bot := core.DeclareCaller(testkit.TopicUsageBotOne.Owner)
	admin := core.DeclareCaller(secrets.admin.Reveal())
	otherBot := testkit.TopicUsageBotTwo.Owner
	badValue := testkit.TopicAddValueRefusals()[0]
	overLimit := testkit.TopicAddCallLimitCases().OverByOne
	valid := []byte(testkit.TopicAddValueFirst)

	mk := func(c core.CallerDeclaration, owner string, supplied bool, items ...[]byte) rmReqTE {
		return rmReqTE{caller: c, key: testkit.TopicKeyPlaceholder, keySupplied: true, items: items, owner: owner, ownerSupplied: supplied}
	}
	removeOnly := func(r rmReqTE) rmReqTE { r.removeOnly = true; return r }
	type pair struct {
		name string
		req  rmReqTE
		want *core.TopicError
	}
	alone := []pair{
		{"tier 3: an undeclared caller", mk(undeclared, "", false, valid), core.ErrTopicCallerIdentityRequired},
		{"tier 4: a bot supplying owner", mk(bot, otherBot, true, valid), core.ErrTopicAdminCallerRequired},
		{"tier 4: admin with no owner", mk(admin, "", false, valid), core.ErrTopicOwnerRequired},
		{"tier 5: an invalid value", removeOnly(mk(admin, otherBot, true, badValue.Items...)), core.TopicValueError(badValue.Pos, badValue.Rule)},
		{"tier 7: over the per-call limit", removeOnly(mk(admin, otherBot, true, overLimit...)), core.TopicValuesOverCallLimitError(testkit.TopicAddCallLimitCases().OverByOneTotal)},
	}
	run := func(t *testing.T, p pair, body func(op string, f rmFormTO) (any, error), want *core.TopicError, forms ...rmFormTO) {
		t.Helper()
		for _, op := range p.req.opsTE() {
			for _, f := range forms {
				res, err := body(op, f)
				assertRmRefusedTE(t, p.name+"/"+op+"/"+f.name, res, err, want, []string{p.req.owner}, secrets.admin, secrets.wrong)
			}
		}
	}
	for _, p := range alone {
		t.Run("premise: "+p.name, func(t *testing.T) {
			run(t, p, func(op string, f rmFormTO) (any, error) { return p.req.run(ctx, op, f, e) }, p.want, rmFormsTO...)
		})
	}

	// Tier 2 over every other.
	for _, p := range alone {
		t.Run("tier 2 over "+p.name+"/open store, probe down", func(t *testing.T) {
			run(t, p, func(op string, f rmFormTO) (any, error) { return p.req.run(ctx, op, f, e, probeDownTE()) },
				core.ErrTopicDatabaseUnavailable, rmFormsTO[0])
		})
		t.Run("tier 2 over "+p.name+"/open store, no store", func(t *testing.T) {
			for _, op := range p.req.opsTE() {
				var res any
				var err error
				if op == "remove" {
					res, err = core.TopicRemove(ctx, nil, testkit.CoreTopicRemoveRequest(p.req.caller, p.req.key, p.req.items...), core.WithTopicDeployment(e.d))
				} else {
					res, err = core.TopicDelete(ctx, nil, testkit.CoreTopicDeleteRequest(p.req.caller, p.req.key), core.WithTopicDeployment(e.d))
				}
				assertRmRefusedTE(t, "no store/"+op, res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
			}
		})
		t.Run("tier 2 over "+p.name+"/state directory, unreadable database", func(t *testing.T) {
			// As the one-shot CLI does: resolve read-only first.
			d, err := core.ResolveTopicDeploymentStateDir(ctx, unreadable)
			if err != nil {
				for _, op := range p.req.opsTE() {
					assertRmRefusedTE(t, "unreadable database/"+op, struct{}{}, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
				}
				return
			}
			t.Fatalf("premise: the unreadable database resolved a deployment %v", d)
		})
	}

	// Classification over an unreadable database, on a deployment resolved
	// before it became unreadable: an accepted declaration must be read.
	t.Run("tier 2 at classification over an accepted bot's call", func(t *testing.T) {
		r := mk(bot, "", false, valid)
		res1, err := core.TopicRemoveStateDir(ctx, unreadable, testkit.CoreTopicRemoveRequest(r.caller, r.key, r.items...), core.WithTopicDeployment(e.d))
		assertRmRefusedTE(t, "classification/remove", res1, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		res2, err := core.TopicDeleteStateDir(ctx, unreadable, testkit.CoreTopicDeleteRequest(r.caller, r.key), core.WithTopicDeployment(e.d))
		assertRmRefusedTE(t, "classification/delete", res2, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
	})

	// Tier 3 over 4, 5 and 7; tier 4 over 5 and 7.
	later := []pair{
		{"tier 3 over 4: undeclared supplying owner", mk(undeclared, otherBot, true, valid), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: wrong secret with an invalid value", removeOnly(mk(wrong, "", false, badValue.Items...)), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: undeclared with a malformed owner", mk(undeclared, testkit.CallerMalformedPosterID, true, valid), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 7: undeclared over the per-call limit", removeOnly(mk(undeclared, "", false, overLimit...)), core.ErrTopicCallerIdentityRequired},
		{"tier 4 over 5: a bot supplying owner, an invalid value", removeOnly(mk(bot, otherBot, true, badValue.Items...)), core.ErrTopicAdminCallerRequired},
		{"tier 4 over 5: a bot supplying a malformed owner", mk(bot, testkit.CallerMalformedPosterID, true, valid), core.ErrTopicAdminCallerRequired},
		{"tier 4 over 7: a bot supplying owner, over the per-call limit", removeOnly(mk(bot, otherBot, true, overLimit...)), core.ErrTopicAdminCallerRequired},
		{"tier 4 over 5: admin with no owner, an invalid value", removeOnly(mk(admin, "", false, badValue.Items...)), core.ErrTopicOwnerRequired},
		{"tier 4 over 7: admin with no owner, over the per-call limit", removeOnly(mk(admin, "", false, overLimit...)), core.ErrTopicOwnerRequired},
	}
	for _, p := range later {
		t.Run(p.name, func(t *testing.T) {
			run(t, p, func(op string, f rmFormTO) (any, error) { return p.req.run(ctx, op, f, e) }, p.want, rmFormsTO...)
		})
	}
}

// TestTopicsErrors_RemoveAndDeleteNoSubmittedTextInErrors: with run-time
// distinctive values for the key, the values, `owner`, `intent` and the
// declaration, no remove or delete error of any tier (2 by the probe, 3, 4, 5,
// 7) contains any of them, nor any secret.
func TestTopicsErrors_RemoveAndDeleteNoSubmittedTextInErrors(t *testing.T) {
	e := newAddEnvTO(t)
	secrets := e.fx.secrets
	ctx := context.Background()
	key, value, intent := distinctTE(t), distinctTE(t), distinctTE(t)
	declared, wellFormed, malformed := distinctPosterTE(t), distinctPosterTE(t), distinctTE(t)
	submitted := []string{key, value, intent, declared, wellFormed, malformed}
	admin := core.DeclareCaller(secrets.admin.Reveal())
	mk := func(c core.CallerDeclaration, owner string, items ...[]byte) rmReqTE {
		return rmReqTE{caller: c, key: key, keySupplied: true, items: items, owner: owner, ownerSupplied: true, intent: intent, intentSupplied: true}
	}
	good := []byte(value)
	overLimit, overLimitTotal := testkit.TopicAddOverLimitOfText(value)
	rows := []struct {
		name string
		req  rmReqTE
		opts []core.TopicOption
		want *core.TopicError
	}{
		{"tier 2", mk(admin, wellFormed, good), []core.TopicOption{probeDownTE()}, core.ErrTopicDatabaseUnavailable},
		{"tier 3, unknown poster", mk(core.DeclareCaller(declared), wellFormed, good), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 4, a bot supplying owner", mk(core.DeclareCaller(testkit.TopicUsageBotOne.Owner), wellFormed, good), nil, core.ErrTopicAdminCallerRequired},
		{"tier 5, an invalid value", func() rmReqTE { r := mk(admin, wellFormed, good, []byte(value+"\x00")); r.removeOnly = true; return r }(), nil,
			core.TopicValueError(1, core.TopicValueHasNUL)},
		{"tier 5, a malformed owner", mk(admin, malformed, good), nil, core.ErrTopicOwnerMalformed},
		{"tier 5, an invalid key", func() rmReqTE { r := mk(admin, wellFormed, good); r.key += "\x00"; return r }(), nil, core.ErrTopicKeyControlOrFormat},
		{"tier 7, the per-call limit", func() rmReqTE { r := mk(admin, wellFormed, overLimit...); r.removeOnly = true; return r }(), nil,
			core.TopicValuesOverCallLimitError(overLimitTotal)},
	}
	for _, f := range rmFormsTO {
		for _, row := range rows {
			for _, op := range row.req.opsTE() {
				t.Run(f.name+"/"+op+"/"+row.name, func(t *testing.T) {
					res, err := row.req.run(ctx, op, f, e, row.opts...)
					assertRmRefusedTE(t, row.name, res, err, row.want, submitted, secrets.admin, secrets.wrong)
				})
			}
		}
	}
}

// TestTopicsErrors_RemoveAndDeleteCheckNoCap: no size cap, Topic cap, value
// cap, storage cap or embedding bound is a tier of remove or delete: with
// every cap at zero or one byte, calls that touch an existing Topic are
// accepted.
func TestTopicsErrors_RemoveAndDeleteCheckNoCap(t *testing.T) {
	e := newAddEnvTO(t)
	first, second := []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueSecond)
	tiny := capOptTO(capsZeroTE().With(testkit.TopicsConfigKeyMaxKeyBytes, 1).With(testkit.TopicsConfigKeyMaxValueBytes, 1))
	for _, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner, key := distinctPosterTE(t), testkit.TopicKeyPlaceholder
			e.rmSeedTO(t, owner, key, first, second)
			res, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, first), tiny)
			rmWantRemoveTO(t, "remove under every cap", res, err, true, false, core.TopicOutcomeRemoved)
			dres, err := f.del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, key), tiny)
			if err != nil || dres != (core.TopicDeleteResult{Found: true, ValuesRemoved: 1}) {
				t.Errorf("delete under every cap: (%+v, %v), want found with 1 value", dres, err)
			}
		})
	}
}

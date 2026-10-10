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
// serve tests'. No internal/topickey text is asserted here: those join
// with Epic 6b. Every text is compared through its exported constant.
//
// Helpers use the TE suffix; the fixture, forms and assertTopicErrorTI
// are topics_identity_test.go's.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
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

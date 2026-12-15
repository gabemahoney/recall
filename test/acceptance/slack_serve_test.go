package acceptance

// Serve wiring of the Slack connector (Reader membership through a served
// instance and the loopback-only base-URL override):
//
//   - a real serve over one slack instance pointed at the fake Slack Web
//     API (testkit.StartSlackServe): admin status, on both surfaces,
//     lists exactly the Reader’s public channel and DMs with their names and
//     kinds from the fake, and every request the fake received is one of
//     its served methods, authenticated with the secrets-file token;
//     admin's per-method request counts on both surfaces equal the
//     fake's counters exactly, so serve sent nothing the fake did not
//     see the connector;
//   - serve with config.ConnectorBaseURLEnvVar set to a non-loopback URL
//     refuses to start with the fixed message naming the variable, never
//     the value;
//   - the supervisor's exported serve allowlist does not hold the
//     variable, so a supervised serve always calls production URLs.
//
// The served run uses the default cycle_interval: the first cycle runs
// at start and the next is minutes away, so the two status reads are
// quiescent. Every wait is bounded polling on admin status.
//
// Not here: in-process Reader listing, routing and unavailable
// channels (internal/ingest/slack/slackconn); the override's own parsing
// rules (internal/config); the harness's stripping of an inherited value
// (testkit).

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// slackServeRow is the part of an admin status conversation row this
// file asserts.
type slackServeRow struct {
	Name string
	Kind string
}

func TestSlackServe_AdminStatusListsReaderMembership(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	srv, err := testkit.StartSlackServe(t, testkit.SlackServeOptions{
		Readers: []testkit.SlackReaderOptions{testkit.SlackDMRosterReaders()[0]},
		Fake:    testkit.SlackDMListFake(),
		Serve:   testkit.ServeOptions{Env: env},
	})
	if err != nil {
		t.Fatalf("testkit.StartSlackServe: %v", err)
	}
	admin := testkit.CallerEnv(callerVarName(t), srv.Secrets.AdminSecret.Reveal())

	ref := func(id string) string {
		r, err := ident.ConversationRef(testkit.ConnectorsInstanceWork, id)
		if err != nil {
			t.Fatalf("ident.ConversationRef: %v", err)
		}
		return r
	}
	want := map[string]slackServeRow{
		ref(fakeslack.ChannelPublic): {Name: fakeslack.ChannelPublicName, Kind: string(ingest.ConversationPublicChannel)},
		ref(fakeslack.DMBotPublic):   {Kind: string(ingest.ConversationDM)},
		ref(fakeslack.DMNonBot):      {Kind: string(ingest.ConversationDM)},
		ref(fakeslack.DMBotToBot):    {Kind: string(ingest.ConversationDM)},
		ref(fakeslack.GroupDMBots):   {Kind: string(ingest.ConversationGroupDM)},
	}

	// The cycle records its request counts after its health, so the
	// wait is for both.
	ctx, cancel := context.WithTimeout(t.Context(), slackCycleWaitTimeout)
	defer cancel()
	deadline := time.Now().Add(slackCycleWaitTimeout)
	for {
		raw, err := testkit.RunCLIStatusOutputCaller(ctx, srv.ServeHarness, true, admin)
		requireStatusNoSecrets(t, "admin status wait", raw, srv.FakeToken, srv.Secrets.AdminSecret)
		requireStatusNoSecrets(t, "admin status wait error", []byte(fmt.Sprint(err)), srv.FakeToken, srv.Secrets.AdminSecret)
		if err != nil {
			t.Fatalf("admin status wait: %v", err)
		}
		var st availability.Status
		if err := json.Unmarshal(raw, &st); err != nil {
			t.Fatalf("decode admin status wait: %v", err)
		}
		if reflect.DeepEqual(slackServeRows(st), want) && maps.Equal(requestCountsOf(t, st, testkit.ConnectorsInstanceWork, testkit.SecretsTokenKey), srv.Fake.TokenCounts(testkit.SecretsTokenKey)) {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			output := srv.Output.String()
			requireStatusNoSecrets(t, "serve output at timeout", []byte(output), srv.FakeToken, srv.Secrets.AdminSecret)
			t.Fatalf("admin status never listed the Reader membership union within %s; last rows %v (err %v)\n--- serve output ---\n%s",
				slackCycleWaitTimeout, slackServeRows(st), err, output)
		}
		time.Sleep(connectorPollInterval)
	}

	readCtx, readCancel := context.WithTimeout(t.Context(), connectorServeTimeout)
	defer readCancel()
	raw := readJSONStatusUntilProbesAnswer(t, readCtx, srv.ServeHarness, admin, "admin", srv.FakeToken, srv.Secrets.AdminSecret)
	statuses := map[string]availability.Status{}
	for surface, b := range raw {
		requireStatusNoSecrets(t, surface+" admin status", b, srv.FakeToken, srv.Secrets.AdminSecret)
		var st availability.Status
		if err := json.Unmarshal(b, &st); err != nil {
			t.Fatalf("%s: decode status: %v", surface, err)
		}
		statuses[surface] = st
		var top struct {
			Connectors []json.RawMessage `json:"connectors"`
		}
		if err := json.Unmarshal(b, &top); err != nil || len(top.Connectors) != 1 {
			t.Fatalf("%s: expected one connector (err %v)", surface, err)
		}
		assertJSONKeys(t, surface+" connector", top.Connectors[0], "", testkit.ConnectorKeysWithTenant(testkit.ConnectorKeysSlackSucceededAdmin))
		assertStatusTenantSample(t, surface, b, true, fakeslack.TeamID)
		assertCredentialJSON(t, surface+" connector", top.Connectors[0], testkit.SecretsTokenKey, true)
		if got := slackServeRows(st); !reflect.DeepEqual(got, want) {
			t.Errorf("%s admin status rows = %v, want %v", surface, got, want)
		}
		e, ok := connectorEntry(st, testkit.ConnectorsInstanceWork)
		if !ok {
			t.Errorf("%s status has no entry for instance %q: %+v", surface, testkit.ConnectorsInstanceWork, st.Connectors)
		}
		// Quiescent (the next cycle is minutes away): the counts equal
		// the fake's counters, every request serve sent included.
		if got, fake := requestCountsOf(t, st, testkit.ConnectorsInstanceWork, testkit.SecretsTokenKey), srv.Fake.TokenCounts(testkit.SecretsTokenKey); len(got) == 0 || !maps.Equal(got, fake) {
			t.Errorf("%s admin request counts %v; want the fake's counters %v", surface, got, fake)
		}
		for _, rc := range e.Credentials[0].RequestCounts {
			if rc.BusiestMinute < 1 || rc.BusiestMinute > rc.Last60Minutes {
				t.Errorf("%s %s: busiest minute %d of %d; want within 1..%d", surface, rc.Method, rc.BusiestMinute, rc.Last60Minutes, rc.Last60Minutes)
			}
		}
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Error(err)
	}

	requests := srv.Fake.Requests()
	requireStatusNoSecrets(t, "fake requests", []byte(fmt.Sprintf("%+v", requests)), srv.FakeToken, srv.Secrets.AdminSecret)
	if srv.Fake.Count(fakeslack.MethodAuthTest) == 0 || srv.Fake.Count(fakeslack.MethodUsersConversations) == 0 || srv.Fake.Count(fakeslack.MethodConversationsInfo) != 0 {
		t.Errorf("fake counts = %v; want serve to have authenticated and listed Reader memberships without conversations.info", srv.Fake.TokenCounts(testkit.SecretsTokenKey))
	}
	if got := srv.Fake.UnknownMethods(); len(got) != 0 {
		t.Errorf("serve called methods the fake does not serve: %v", got)
	}
	for _, q := range requests {
		if q.TokenName != testkit.SecretsTokenKey || q.TeamID != fakeslack.TeamID || q.UserID != fakeslack.UserDMBotPublic || !slices.Contains(fakeslack.Methods, q.Method) || q.Error == fakeslack.ErrInvalidAuth || q.Error == fakeslack.ErrNotAuthed {
			t.Errorf("request %s answered %d %q; want a served method with the secrets-file token", q.Method, q.Status, q.Error)
		}
	}
	testkit.AssertNoSecrets(t, "serve output", []byte(srv.Output.String()), srv.FakeToken, srv.Secrets.AdminSecret)
}

// requestCountsOf selects one instance and Credential, never combining keys.
// Missing entries yield no counts; duplicate keys or methods fail explicitly.
func requestCountsOf(t *testing.T, st availability.Status, instance, credential string) map[string]int {
	t.Helper()
	out := map[string]int{}
	if e, ok := connectorEntry(st, instance); ok {
		found := false
		for _, c := range e.Credentials {
			if c.Key != credential {
				continue
			}
			if found {
				t.Fatal("status repeats the selected Credential")
			}
			found = true
			for _, rc := range c.RequestCounts {
				if _, duplicate := out[rc.Method]; duplicate {
					t.Fatalf("status repeats method %q under the selected Credential", rc.Method)
				}
				out[rc.Method] = rc.Last60Minutes
			}
		}
	}
	return out
}

// slackServeRows maps each conversation row's ref to its name and kind.
func slackServeRows(st availability.Status) map[string]slackServeRow {
	out := map[string]slackServeRow{}
	for _, c := range st.Conversations {
		row := slackServeRow{Kind: c.Kind}
		if c.Name != nil {
			row.Name = *c.Name
		}
		out[c.Ref] = row
	}
	return out
}

func TestSlackServe_NonLoopbackBaseURLRefusesToStart(t *testing.T) {
	t.Parallel()
	// A documentation address (RFC 5737), built at run time.
	value := (&url.URL{Scheme: "http", Host: net.IPv4(192, 0, 2, 1).String(), Path: fakeslack.APIPath}).String()
	code, out := runServeExpectingExit(t, t.TempDir(), []string{config.ConnectorBaseURLEnvVar + "=" + value})
	if code == 0 {
		t.Fatalf("serve exited 0 with %s set to a non-loopback URL; want a refusal\n%s", config.ConnectorBaseURLEnvVar, out)
	}
	assertOutputContains(t, out, config.ErrConnectorBaseURLNotLoopback.Error())
	if strings.Contains(string(out), value) {
		t.Errorf("serve output echoes the variable's value:\n%s", out)
	}
}

func TestSlackServe_SupervisorNeverPassesTheBaseURLOverride(t *testing.T) {
	t.Parallel()
	for _, e := range supervise.ServeEnvAllowlist {
		if e.Name == config.ConnectorBaseURLEnvVar {
			t.Errorf("supervise.ServeEnvAllowlist holds %s (%+v); a supervised serve must never get it", config.ConnectorBaseURLEnvVar, e)
		}
	}
}

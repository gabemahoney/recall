// Scope: kind-only Cutover Purge status applicability before any cycle or
// persisted state, and agreement with each real connector's opt-in capability.
package config_test

import (
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

func TestConnectorInstanceConfig_TakesCutoverPurge(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  config.ConnectorInstanceConfig
		want bool
	}{
		{"slack enabled", config.ConnectorInstanceConfig{Kind: config.ConnectorKindSlack, Enabled: true}, true},
		{"slack disabled", config.ConnectorInstanceConfig{Kind: config.ConnectorKindSlack}, true},
		{"jsonl enabled", config.ConnectorInstanceConfig{Kind: config.ConnectorKindJSONL, Enabled: true}, false},
		{"jsonl disabled", config.ConnectorInstanceConfig{Kind: config.ConnectorKindJSONL}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.TakesCutoverPurge(); got != tc.want {
				t.Fatalf("TakesCutoverPurge() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestConnectorInstanceConfig_CutoverPurgeCapability(t *testing.T) {
	t.Parallel()
	// Keep this kind table aligned with config's connectorsKindKeys and
	// serve.newConnector. Inspect the shared harnesses' production connectors;
	// a capability is independent of any particular listing's outcome.
	for _, tc := range []struct {
		kind  string
		build func(*testing.T) (config.ConnectorInstanceConfig, ingest.Connector)
	}{
		{
			kind: config.ConnectorKindSlack,
			build: func(t *testing.T) (config.ConnectorInstanceConfig, ingest.Connector) {
				h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
					Clock: testkit.NewTestClock(testkit.ContractEpoch),
				}})
				return h.Slack.Config, h.Slack.Connector
			},
		},
		{
			kind: config.ConnectorKindJSONL,
			build: func(t *testing.T) (config.ConnectorInstanceConfig, ingest.Connector) {
				h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{
					Fixture:  testkit.JSONLFixtureMain,
					Instance: testkit.ConnectorsInstanceWork,
					Clock:    testkit.NewTestClock(testkit.ContractEpoch),
				}})
				fixture := testkit.ConnectorsSingle(h.JSONL.Path)
				cfg, err := config.ParseConnectorsConfig(config.ConnectorsConfigFileName, fixture.Data)
				if err != nil {
					t.Fatalf("parse JSONL config fixture: %v", err)
				}
				return cfg.Instances[0], h.JSONL.Connector
			},
		},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			cfg, conn := tc.build(t)
			if cfg.Kind != tc.kind {
				t.Fatalf("config kind = %q, want %q", cfg.Kind, tc.kind)
			}
			_, capable := conn.(ingest.ExhaustiveLister)
			if got := cfg.TakesCutoverPurge(); got != capable {
				t.Fatalf("TakesCutoverPurge() = %t, but %T implements ingest.ExhaustiveLister = %t", got, conn, capable)
			}
		})
	}
}

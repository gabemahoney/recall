// Scope: kind-only Cutover Purge status applicability before any cycle or
// persisted state. The connector capability pin belongs to cutover integration.
package config_test

import (
	"testing"

	"github.com/gabemahoney/recall/internal/config"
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

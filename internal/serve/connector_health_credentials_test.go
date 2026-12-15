package serve

// Scope: the real store-backed Credential join against the captured configuration
// view, including multiple keys before production configuration supports them.
// Provider construction and current Slack configuration are covered externally.

import (
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
)

func TestConnectorHealthSource_ConfiguredCredentialJoin(t *testing.T) {
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	now := time.Date(2026, 3, 4, 12, 0, 0, 0, time.UTC)
	const instance = "count-source"
	counts := []store.RequestCount{
		{Credential: "a_reader", Method: "test.members", Minute: now, Count: 2},
		{Credential: "z_reader", Method: "test.history", Minute: now, Count: 11},
		{Credential: "a_reader", Method: "test.history", Minute: now, Count: 3},
		{Credential: "a_reader", Method: "test.history", Minute: now.Add(-time.Minute), Count: 4},
		{Credential: "retired_reader", Method: "test.history", Minute: now, Count: 99},
	}
	if err := s.AddRequestCounts(t.Context(), instance, counts, time.Time{}); err != nil {
		t.Fatal(err)
	}
	// The same key under another instance must not contribute to this one.
	if err := s.AddRequestCounts(t.Context(), "other-source", []store.RequestCount{
		{Credential: "z_reader", Method: "test.history", Minute: now, Count: 88},
	}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	source := connectorHealthSource{
		store: s, enabled: []string{instance},
		configured: map[string]connectorInstanceView{
			instance: {credentials: []string{"z_reader", "unrecorded_reader", "a_reader"}},
		},
	}
	want := []availability.ConnectorCredentialStatus{
		{Key: "z_reader", RequestCounts: []availability.ConnectorRequestCount{
			{Method: "test.history", Last60Minutes: 11, BusiestMinute: 11},
		}},
		{Key: "unrecorded_reader", RequestCounts: []availability.ConnectorRequestCount{}},
		{Key: "a_reader", RequestCounts: []availability.ConnectorRequestCount{
			{Method: "test.history", Last60Minutes: 7, BusiestMinute: 4},
			{Method: "test.members", Last60Minutes: 2, BusiestMinute: 2},
		}},
	}
	got, err := source.ConnectorHealthAt(t.Context(), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Name != instance || got[0].Recorded || got[0].Credentials == nil {
		t.Fatalf("health records = %+v, want one unrecorded instance with configured Credentials", got)
	}
	if !reflect.DeepEqual(*got[0].Credentials, want) {
		t.Fatalf("Credentials = %+v, want %+v", *got[0].Credentials, want)
	}
	// An earlier returned record is not shared with a subsequent read.
	(*got[0].Credentials)[0].Key = "changed_reader"
	(*got[0].Credentials)[2].RequestCounts[0].Last60Minutes = 999
	again, err := source.ConnectorHealthAt(t.Context(), now)
	if err != nil || len(again) != 1 || again[0].Credentials == nil {
		t.Fatalf("subsequent read = %+v (%v), want one record with Credentials", again, err)
	}
	if !reflect.DeepEqual(*again[0].Credentials, want) {
		t.Fatalf("subsequent Credentials = %+v, want unchanged %+v", *again[0].Credentials, want)
	}
}

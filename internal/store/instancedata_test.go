package store_test

// Scope: store.InstanceDataNames (SR-1.1, SR-3.1, SR-3.4, SR-17) over
// databases written the way production writes them: in-process JSONL
// connector cycles report exactly their instances, sorted, including
// while a store holds the database open; the testkit corpus and legacy
// Slack items never count; and probing a populated database leaves its
// file bytes and user_version unchanged, after which the store opens
// as usual.
//
// Not here: withReadOnlyDB's open contract, pre-connector schemas,
// each data kind alone and connector state that is not instance data
// (readonly_test.go, package store, which has the schema-test seams);
// the core seam (internal/core/instancedata_test.go).

import (
	"context"
	"encoding/binary"
	"os"
	"reflect"
	"sort"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func probeNames(t *testing.T, stateDir string) []string {
	t.Helper()
	names, err := store.InstanceDataNames(context.Background(), stateDir)
	if err != nil {
		t.Fatalf("InstanceDataNames: %v", err)
	}
	return names
}

// dbFile returns the database file's bytes and the user_version in its
// header (offset 60, big-endian), read without opening SQLite.
func dbFile(t *testing.T, stateDir string) ([]byte, int) {
	t.Helper()
	b, err := os.ReadFile(config.DBPath(stateDir))
	if err != nil {
		t.Fatalf("read database file: %v", err)
	}
	if len(b) < 64 {
		t.Fatalf("database file is %d bytes, too short for a header", len(b))
	}
	return b, int(binary.BigEndian.Uint32(b[60:64]))
}

func TestInstanceDataNames_JSONLCyclesReportExactlyTheirInstances(t *testing.T) {
	state := testkit.PrepareConnectorInstanceData(t)
	if got, want := probeNames(t, state.StateDir), []string{testkit.ConnectorsInstanceWork}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after one instance's cycle: InstanceDataNames = %v, want %v", got, want)
	}

	// A second instance's cycle into the same database, probed while
	// its store is still open (its writes may sit in the WAL).
	h := testkit.Load(t, testkit.Options{
		StateDir: state.StateDir,
		JSONL:    &testkit.JSONLOptions{Instance: testkit.ConnectorsInstanceHome},
	})
	want := []string{testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome}
	sort.Strings(want)
	if got := probeNames(t, state.StateDir); !reflect.DeepEqual(got, want) {
		t.Fatalf("with the store open: InstanceDataNames = %v, want %v", got, want)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	if got := probeNames(t, state.StateDir); !reflect.DeepEqual(got, want) {
		t.Fatalf("after close: InstanceDataNames = %v, want %v", got, want)
	}
}

func TestInstanceDataNames_LegacyItemsNeverCount(t *testing.T) {
	ctx := context.Background()
	h := testkit.Load(t)
	ts := testkit.SlackIngestNewTs
	if _, err := h.Store.InsertItem(ctx, coretype.Item{
		Source:     ident.ReservedInstanceName,
		ExternalID: testkit.SlackIngestChannelID + ":" + ts,
		Scope:      testkit.SlackIngestChannelID,
		Timestamp:  testkit.ContractEpoch,
		Author:     testkit.SlackIngestAuthorUserID,
		Text:       testkit.SlackIngestNewText,
	}); err != nil {
		t.Fatalf("InsertItem (legacy Slack item): %v", err)
	}
	for _, source := range []string{testkit.SourceSlackfake, ident.ReservedInstanceName} {
		n, err := h.Store.CountItems(ctx, store.ListFilter{Source: source})
		if err != nil || n == 0 {
			t.Fatalf("precondition: items of source %q = (%d, %v), want present", source, n, err)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	if got := probeNames(t, h.StateDir); len(got) != 0 {
		t.Fatalf("InstanceDataNames = %v, want empty: legacy items are not instance data", got)
	}
}

func TestInstanceDataNames_LeavesPopulatedDatabaseUnchanged(t *testing.T) {
	state := testkit.PrepareConnectorInstanceData(t)
	before, version := dbFile(t, state.StateDir)
	want := []string{testkit.ConnectorsInstanceWork}

	for i := 0; i < 2; i++ {
		if got := probeNames(t, state.StateDir); !reflect.DeepEqual(got, want) {
			t.Fatalf("probe %d: InstanceDataNames = %v, want %v", i+1, got, want)
		}
	}
	after, versionAfter := dbFile(t, state.StateDir)
	if versionAfter != version {
		t.Errorf("user_version after probe = %d, want %d", versionAfter, version)
	}
	if !reflect.DeepEqual(after, before) {
		t.Errorf("database file changed: %d bytes before, %d after", len(before), len(after))
	}

	// Whatever the read-only open left beside the file, the store opens
	// over it and still holds the data.
	s, err := store.Open(state.StateDir)
	if err != nil {
		t.Fatalf("store.Open after probe: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	posters, err := s.ListPosterIDs(context.Background(), testkit.ConnectorsInstanceWork)
	if err != nil || len(posters) == 0 {
		t.Fatalf("ListPosterIDs after probe = (%v, %v), want the instance's posters", posters, err)
	}
}

package store_test

// Scope: ConnectorItemsInRange (connector_presence.go), the read side of
// presence-derived deletes: the connector items of one (source, scope)
// whose stored second is within a closed range of unix seconds, with
// their thread keys, in time order; only those carrying a thread key
// when one is given; never a legacy item, another conversation's or
// another instance's; a thread key of "" for metadata that is not JSON.
//
// Not here: which of these core deletes, the whole-second alignment of
// a report's bounds and the delete path (internal/core/
// connector_presence_test.go). rkAt, rkItemIn, connectorMeta
// and keyedMeta come from thread_keys_test.go, must from
// connector_store_test.go.

import (
	"context"
	"reflect"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// rangeItem stores message n of (source, scope) as a connector item
// with metadata and returns it as ConnectorItemsInRange lists it.
func rangeItem(t *testing.T, s *store.Store, source, scope string, n int, metadata, threadKey string) store.ConnectorRangeItem {
	t.Helper()
	ext := testkit.FakeExternalID(scope, testkit.ContractMessageID(n))
	it, err := s.InsertConnectorItem(context.Background(), store.ConnectorItemInsert{
		Item: coretype.Item{
			Source: source, ExternalID: ext, Scope: scope, Timestamp: rkAt(n),
			Author: testkit.ContractPosterID, Text: testkit.ContractMessageText, MetadataJSON: metadata,
		},
		ConversationRef: source + ":" + scope,
		RawTextHash:     core.RawTextHash(testkit.ContractMessageText),
		Posters:         []string{testkit.ContractPosterID},
	})
	must(t, err, "InsertConnectorItem")
	return store.ConnectorRangeItem{ItemID: it.ID, ExternalID: ext, ThreadKey: threadKey}
}

func TestConnectorItemsInRange_ListsTheRangesConnectorItemsWithTheirThreadKeys(t *testing.T) {
	ctx := context.Background()
	s := testkit.OpenEmptyStore(t).Store
	for _, c := range []store.ConversationDescriptor{
		primaryConversation,
		{Instance: testkit.ContractInstance, NativeID: testkit.ContractConversationNativeOther, Kind: string(ingest.ConversationPublicChannel)},
		{Instance: testkit.ContractInstanceOther, NativeID: testkit.ContractConversationNative, Kind: string(ingest.ConversationPublicChannel)},
	} {
		must(t, s.UpsertConversation(ctx, c), "UpsertConversation")
	}
	inst, conv := testkit.ContractInstance, testkit.ContractConversationNative
	root := testkit.ContractMessageID(2)
	plain := rangeItem(t, s, inst, conv, 1, connectorMeta(t), "")
	rootItem := rangeItem(t, s, inst, conv, 2, keyedMeta(t, root), root)
	reply := rangeItem(t, s, inst, conv, 3, keyedMeta(t, root), root)
	rkItemIn(t, s, inst, conv, 4, connectorMeta(t), testkit.ContractMessageText) // legacy: no connector data
	notJSON := rangeItem(t, s, inst, conv, 5, testkit.ContractMessageText, "")
	otherConv := rangeItem(t, s, inst, testkit.ContractConversationNativeOther, 1, connectorMeta(t), "")
	otherInst := rangeItem(t, s, testkit.ContractInstanceOther, conv, 1, connectorMeta(t), "")

	sec := func(n int) int64 { return rkAt(n).Unix() }
	cases := []struct {
		name         string
		source, conv string
		threadKey    string
		from, to     int64
		want         []store.ConnectorRangeItem
	}{
		{"the whole range lists the connector items in time order, never a legacy item",
			inst, conv, "", sec(1), sec(5), []store.ConnectorRangeItem{plain, rootItem, reply, notJSON}},
		{"both bounds are included", inst, conv, "", sec(2), sec(3), []store.ConnectorRangeItem{rootItem, reply}},
		{"a range of one second lists the item of that second", inst, conv, "", sec(3), sec(3), []store.ConnectorRangeItem{reply}},
		{"bounds one second inside two items leave them out", inst, conv, "", sec(1) + 1, sec(3) - 1, []store.ConnectorRangeItem{rootItem}},
		{"a thread key lists only the items carrying it", inst, conv, root, sec(1), sec(5), []store.ConnectorRangeItem{rootItem, reply}},
		{"a thread key and a range list the thread's items in the range", inst, conv, root, sec(3), sec(5), []store.ConnectorRangeItem{reply}},
		{"another conversation lists only its own", inst, testkit.ContractConversationNativeOther, "", sec(1), sec(5), []store.ConnectorRangeItem{otherConv}},
		{"another instance lists only its own", testkit.ContractInstanceOther, conv, "", sec(1), sec(5), []store.ConnectorRangeItem{otherInst}},
		{"a range ending before it starts lists none", inst, conv, "", sec(5), sec(1), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.ConnectorItemsInRange(ctx, tc.source, tc.conv, tc.threadKey, tc.from, tc.to)
			must(t, err, "ConnectorItemsInRange")
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("ConnectorItemsInRange = %+v, want %+v", got, tc.want)
			}
		})
	}
}

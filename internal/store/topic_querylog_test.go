package store_test

// Topic log storage: atomic row pairs, faithful nullable columns, duplicate
// refusal, TEXT JSON storage and recovery after either logging table fails.

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicQueryLog_RoundTrip(t *testing.T) {
	ns := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	ni := func(n int64) sql.NullInt64 { return sql.NullInt64{Int64: n, Valid: true} }
	for _, shape := range []string{"search", "page", "write", "refusal", "usage"} {
		t.Run(shape, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			s, err := store.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			recorder := testkit.RecordTopicTx(t, s)
			params := testkit.TopicLogParams{Key: testkit.TopicKeyArg(testkit.TopicKeyPlaceholder)}
			rec := store.TopicQueryLogRecord{RequestID: testkit.TopicLogMarker(t), Timestamp: 123, Surface: string(core.SurfaceCLI), LatencyMS: 7, Operation: core.TopicOperationAdd, TopicParamsJSON: testkit.EncodeTopicLogParams(t, params)}
			switch shape {
			case "search":
				rec.Operation = core.TopicOperationSearch
				rec.Text = ns(testkit.TopicSearchWordA)
				rec.Intent = ns(testkit.TopicKeyPlaceholder)
				rec.Mode = ns(core.TopicSearchModeLexical)
				rec.K = ni(core.DefaultK)
				rec.ResultCount = ni(2)
				rec.HasMore = sql.NullBool{Bool: true, Valid: true}
			case "page":
				rec.Operation = core.TopicOperationGet
				rec.K = ni(core.DefaultK)
				rec.ResultCount = ni(0)
				rec.HasMore = sql.NullBool{Valid: true}
			case "write":
				rec.ResultCount = ni(0)
			case "refusal":
				rec.Refused = true
				rec.RefusalReason = ns(core.ErrTopicKeyRequired.Error())
				rec.ResultCount = ni(0)
			case "usage":
				rec.Operation = core.TopicOperationUsage
			}
			if err := s.InsertTopicQueryLog(ctx, rec); err != nil {
				t.Fatal(err)
			}
			if len(recorder.Records()) != 0 {
				t.Fatal("logging emitted a Topic transaction/spacing record")
			}
			rows, err := testkit.ReadQueryLog(ctx, s)
			if err != nil || len(rows) != 1 {
				t.Fatalf("rows=%d err=%v", len(rows), err)
			}
			e := rows[0]
			disk, err := testkit.ReadQueryLogStateDir(ctx, dir)
			if err != nil || !reflect.DeepEqual(disk, rows) {
				t.Fatalf("state-dir reader differs: %v", err)
			}
			byID, found, err := testkit.ReadQueryLogByRequestIDStateDir(ctx, dir, rec.RequestID)
			if err != nil || !found || byID != e {
				t.Fatalf("request-id reader differs: %v", err)
			}
			if e.RequestID != rec.RequestID || e.Timestamp != rec.Timestamp || string(e.Surface) != rec.Surface || e.Text != rec.Text || e.Intent != rec.Intent || e.Mode != rec.Mode || e.K != rec.K || e.Refused != rec.Refused || e.RefusalReason != rec.RefusalReason || e.LatencyMS != ni(rec.LatencyMS) || e.ResultCount != rec.ResultCount || e.HasMore != rec.HasMore || e.Operation != ns(rec.Operation) || e.TopicParamsJSON != ns(rec.TopicParamsJSON) || e.FiltersJSON.Valid || e.HalfLifeDays.Valid {
				t.Fatalf("roundtrip fields differ: %+v", e)
			}
			if got := testkit.DecodeTopicLogParams(t, e); !reflect.DeepEqual(got, params) {
				t.Fatal("parameters changed")
			}
			if n, err := testkit.CountTopicQueryLog(ctx, s); err != nil || n != 1 {
				t.Fatalf("companions=%d err=%v", n, err)
			}
			if n, err := testkit.CountQueryResults(ctx, s); err != nil || n != 0 {
				t.Fatalf("results=%d err=%v", n, err)
			}
			if classes, err := testkit.TopicParamsStorageClass(ctx, s); err != nil || !reflect.DeepEqual(classes, []string{"text"}) {
				t.Fatalf("storage class=%v err=%v", classes, err)
			}
		})
	}
}

func TestTopicQueryLog_AtomicFailuresAndRecovery(t *testing.T) {
	for _, broken := range []string{"companion", "parent", "duplicate"} {
		t.Run(broken, func(t *testing.T) {
			ctx := context.Background()
			s, err := store.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			testkit.RecordTopicTx(t, s)
			rec := store.TopicQueryLogRecord{RequestID: testkit.TopicLogMarker(t), Operation: core.TopicOperationUsage, TopicParamsJSON: testkit.EncodeTopicLogParams(t, testkit.TopicLogParams{})}
			var restore func(context.Context, *store.Store) error
			switch broken {
			case "companion":
				err = testkit.BreakTopicQueryLog(ctx, s)
				restore = testkit.RestoreTopicQueryLog
			case "parent":
				err = testkit.BreakQueryLog(ctx, s)
				restore = testkit.RestoreQueryLog
			case "duplicate":
				err = s.InsertTopicQueryLog(ctx, rec)
			}
			if err != nil {
				t.Fatal(err)
			}
			err = s.InsertTopicQueryLog(ctx, rec)
			if err == nil || !strings.Contains(err.Error(), "store.InsertTopicQueryLog:") {
				t.Fatalf("wanted wrapped failure, got %v", err)
			}
			if restore != nil {
				if err := restore(ctx, s); err != nil {
					t.Fatal(err)
				}
			}
			rows, err := testkit.ReadQueryLog(ctx, s)
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			if broken == "duplicate" {
				want = 1
			}
			if len(rows) != want {
				t.Fatalf("parent rows=%d want=%d", len(rows), want)
			}
			if n, err := testkit.CountTopicQueryLog(ctx, s); err != nil || n != want {
				t.Fatalf("companions=%d want=%d err=%v", n, want, err)
			}
			fks, err := testkit.QueryLogForeignKeys(ctx, s)
			if err != nil {
				t.Fatal(err)
			}
			for _, table := range []string{"topic_query_log", "query_results"} {
				if !reflect.DeepEqual(fks[table], []string{"query_log"}) {
					t.Fatalf("%s foreign keys=%v", table, fks[table])
				}
			}
			rec.RequestID = testkit.TopicLogMarker(t)
			if err := s.InsertTopicQueryLog(ctx, rec); err != nil {
				t.Fatalf("restore did not recover: %v", err)
			}
			rows, err = testkit.ReadQueryLog(ctx, s)
			if err != nil || len(rows) != want+1 {
				t.Fatalf("recovered rows=%d err=%v", len(rows), err)
			}
			for i := 1; i < len(rows); i++ {
				if rows[i].ID <= rows[i-1].ID {
					t.Fatal("reader lost id order")
				}
			}
		})
	}
}

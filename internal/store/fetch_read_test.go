package store

// Fetch's restricted store projection and read-only transaction
// cleanup. Core fetch tests own chain sizing and synchronized snapshot evidence.

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

func TestReadFetchSnapshot_RestrictionAndFields(t *testing.T) {
	fx := seedVisStore(t)
	ids := fx.allIDs()
	ids = append(ids, ids[len(ids)-1]+100)
	slices.Reverse(ids)
	fx.Items[0].SourceRef = "fetch-reference"
	if _, err := fx.S.db.ExecContext(fx.Ctx, `UPDATE items SET source_ref = ? WHERE id = ?`, fx.Items[0].SourceRef, fx.Items[0].ID); err != nil {
		t.Fatal(err)
	}
	// Existing NULL/empty scope rows also exercise nullable optional metadata.
	if _, err := fx.S.db.ExecContext(fx.Ctx, `UPDATE items SET metadata_json = ? WHERE id = ?`, `{"conversation_name":"stored <& name","conversation_kind":"private_channel","unrelated":"not exposed"}`, fx.Items[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.S.db.ExecContext(fx.Ctx, `UPDATE items SET metadata_json = ? WHERE id = ?`, `not JSON`, fx.Items[1].ID); err != nil {
		t.Fatal(err)
	}
	fx.Items[6].Author = ""
	if _, err := fx.S.db.ExecContext(fx.Ctx, `UPDATE items SET author = NULL WHERE id = ?`, fx.Items[6].ID); err != nil {
		t.Fatal(err)
	}
	for _, tc := range visRestrictionCases() {
		t.Run(tc.name, func(t *testing.T) {
			wantIDs := fx.allIDs()
			if tc.visible != nil {
				wantIDs = fx.idsIn(tc.visible...)
			}
			want := map[int64]FetchItem{}
			for _, it := range fx.Items {
				if slices.Contains(wantIDs, it.ID) {
					want[it.ID] = FetchItem{ID: it.ID, Source: it.Source, Scope: it.Scope, Timestamp: it.Timestamp.UTC(), Author: it.Author, SourceRef: it.SourceRef, Text: it.Text}
					if it.ID == fx.Items[0].ID {
						item := want[it.ID]
						item.ConversationName, item.ConversationKind = "stored <& name", "private_channel"
						want[it.ID] = item
					}
				}
			}
			calls := 0
			err := fx.S.ReadFetchSnapshot(t.Context(), ids, tc.r, func(batch []int64, got map[int64]FetchItem) (bool, error) {
				calls++
				if !slices.Equal(batch, ids) || !reflect.DeepEqual(got, want) {
					t.Errorf("batch/fields differ: batch=%v items=%+v want=%+v", batch, got, want)
				}
				for _, it := range got {
					if it.Timestamp.Location() != time.UTC {
						t.Error("timestamp is not UTC")
					}
				}
				return true, nil
			})
			if err != nil || calls != 1 {
				t.Fatalf("ReadFetchSnapshot: calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestReadFetchSnapshot_ReadOnlyAndRelease(t *testing.T) {
	for _, exit := range []string{"complete", "stop", "callback error", "cancel"} {
		t.Run(exit, func(t *testing.T) {
			fx := seedVisStore(t)
			fx.S.db.SetMaxOpenConns(1)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			conn, err := fx.S.db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var raw *sqlite3.Conn
			if err := conn.Raw(func(dc any) error { raw = dc.(sqlite3driver.Conn).Raw(); return nil }); err != nil {
				t.Fatal(err)
			}
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			// The extra absent IDs force a second batch when the visitor continues.
			ids := fx.allIDs()
			for len(ids) <= FetchBatchSize {
				ids = append(ids, int64(len(ids)+10_000))
			}
			injected := errors.New("visitor failure")
			calls := 0
			err = fx.S.ReadFetchSnapshot(ctx, ids, Unrestricted(), func(_ []int64, _ map[int64]FetchItem) (bool, error) {
				calls++
				if raw.GetAutocommit() {
					t.Error("visitor is outside the read transaction")
				}
				// This handle is used synchronously after rows are closed, while
				// the production transaction owns the sole driver connection.
				if err := raw.Exec(`UPDATE items SET text = text WHERE 0`); !errors.Is(err, sqlite3.READONLY) {
					t.Errorf("write in read-only snapshot: %v", err)
				}
				switch exit {
				case "stop":
					return false, nil
				case "callback error":
					return false, injected
				case "cancel":
					cancel()
				}
				return true, nil
			})
			switch exit {
			case "callback error":
				if !errors.Is(err, injected) {
					t.Fatalf("lost visitor error: %v", err)
				}
			case "cancel":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("lost cancellation: %v", err)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
			}
			wantCalls := 1
			if exit == "complete" {
				wantCalls = 2
			}
			if calls != wantCalls {
				t.Fatalf("visitor calls=%d want=%d", calls, wantCalls)
			}
			// Acquiring from a one-connection pool proves release; querying and
			// writing again prove no read transaction/query_only state leaked.
			cleanupCtx, cleanupCancel := context.WithTimeout(t.Context(), time.Minute)
			defer cleanupCancel()
			check, err := fx.S.db.Conn(cleanupCtx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := check.Close(); err != nil {
					t.Error(err)
				}
			}()
			if err := check.Raw(func(dc any) error {
				if !dc.(sqlite3driver.Conn).Raw().GetAutocommit() {
					return errors.New("read transaction leaked")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := check.ExecContext(cleanupCtx, `UPDATE items SET text = text WHERE 0`); err != nil {
				t.Fatalf("query_only leaked after return: %v", err)
			}
		})
	}
}

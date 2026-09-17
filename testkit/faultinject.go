package testkit

// Fault-injection helpers for atomicity tests (E11 Task 1/2 SR-1.5).
//
// # Why triggers, not a wrapped database/sql driver
//
// The obvious "standard trick" for nth-write fault injection is to
// register a wrapped driver via database/sql and swap it in. The
// production store hardcodes the ncruces "sqlite3" driver name in
// store.Open (see internal/store/store.go), and the *sql.DB field on
// Store is unexported — so a testkit-side wrapper cannot reach into
// the store's construction path without either duplicating Open or
// modifying production code. Both were rejected: duplicating Open
// bit-rots the DSN/PRAGMA setup, and modifying production is out of
// scope for TEST-WRITER work.
//
// SQL triggers reach the same seam from the other side. A temp
// BEFORE-UPDATE / BEFORE-DELETE trigger runs INSIDE any transaction
// that touches the target table, RAISE(ABORT, …) bubbles up as an
// error and forces SQLite to roll the whole tx back — which is
// exactly the mid-tx atomicity contract we want to exercise. The
// helpers below install (and t.Cleanup-remove) that trigger.
//
// Reusability: FaultOn is generic over (table, event, when, name) so a
// future test that needs to fault a different write path can call it
// without touching this file.

import (
	"context"
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
)

// FaultEvent names the SQLite trigger event the fault fires on.
type FaultEvent string

const (
	// FaultEventInsert fires the fault on INSERT into the target table.
	FaultEventInsert FaultEvent = "INSERT"
	// FaultEventUpdate fires the fault on UPDATE of the target table.
	FaultEventUpdate FaultEvent = "UPDATE"
	// FaultEventDelete fires the fault on DELETE from the target table.
	FaultEventDelete FaultEvent = "DELETE"
)

// FaultWhen selects trigger timing.
type FaultWhen string

const (
	// FaultBefore fires the RAISE(ABORT) before the target row change
	// is applied — nothing on the target row lands.
	FaultBefore FaultWhen = "BEFORE"
	// FaultAfter fires the RAISE(ABORT) after the target row change is
	// applied inside the trigger's statement scope; the enclosing tx
	// is still rolled back by SQLite's error propagation, so the
	// atomicity contract holds either way.
	FaultAfter FaultWhen = "AFTER"
)

// FaultSpec configures a single write-fault trigger. Message is the
// SQLite ABORT message the assertion suite matches against.
type FaultSpec struct {
	// Table is the physical table the fault triggers on (SQLite forbids
	// triggers on virtual tables including FTS5's search_fts, so the
	// helper picks a concrete table on the transaction's write path —
	// items for edit, items for delete).
	Table string
	// Event is INSERT / UPDATE / DELETE — the write that triggers the
	// fault.
	Event FaultEvent
	// When is BEFORE or AFTER the target write within the trigger scope.
	When FaultWhen
	// Message is the raised ABORT message. Callers assert on this
	// substring to prove the fault landed and no unrelated error masked it.
	Message string
	// Name is a stable trigger name (kept as a TEMP trigger so it never
	// leaks past the connection lifetime). Two concurrent tests use
	// distinct names so cleanup is unambiguous.
	Name string
}

// InstallFault registers a temp SQLite trigger implementing spec on
// the given store and wires cleanup so the trigger is dropped when
// the test ends. Idempotent: a second install with the same Name
// replaces the prior trigger.
//
// Returns a Clear func the caller may invoke early (e.g., between the
// "faulty" and "clean retry" halves of a table-driven atomicity test).
// The cleanup registered on tb still runs at test end, so calling Clear
// multiple times is safe.
func InstallFault(tb testing.TB, s *store.Store, spec FaultSpec) (clear func()) {
	tb.Helper()
	if s == nil || s.DB() == nil {
		tb.Fatalf("testkit.InstallFault: nil store")
	}
	if spec.Table == "" || spec.Event == "" || spec.When == "" || spec.Name == "" {
		tb.Fatalf("testkit.InstallFault: incomplete spec %+v", spec)
	}
	if spec.Message == "" {
		spec.Message = "testkit fault"
	}
	ctx := context.Background()
	// Drop first so re-install is deterministic.
	if _, err := s.DB().ExecContext(ctx,
		fmt.Sprintf(`DROP TRIGGER IF EXISTS temp.%s`, spec.Name),
	); err != nil {
		tb.Fatalf("testkit.InstallFault: drop prior trigger %q: %v", spec.Name, err)
	}
	stmt := fmt.Sprintf(
		`CREATE TEMP TRIGGER %s %s %s ON %s
		 BEGIN
		     SELECT RAISE(ABORT, %s);
		 END`,
		spec.Name, spec.When, spec.Event, spec.Table, sqlQuoteLiteral(spec.Message),
	)
	if _, err := s.DB().ExecContext(ctx, stmt); err != nil {
		tb.Fatalf("testkit.InstallFault: create trigger %q: %v", spec.Name, err)
	}
	cleared := false
	clear = func() {
		if cleared {
			return
		}
		cleared = true
		if _, err := s.DB().ExecContext(ctx,
			fmt.Sprintf(`DROP TRIGGER IF EXISTS temp.%s`, spec.Name),
		); err != nil {
			tb.Logf("testkit.InstallFault.clear: drop trigger %q: %v", spec.Name, err)
		}
	}
	tb.Cleanup(clear)
	return clear
}

// sqlQuoteLiteral produces a single-quoted SQL string literal safe to
// embed in DDL. Doubles any embedded single quotes.
func sqlQuoteLiteral(s string) string {
	out := make([]byte, 0, len(s)+2)
	out = append(out, '\'')
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			out = append(out, '\'', '\'')
			continue
		}
		out = append(out, s[i])
	}
	out = append(out, '\'')
	return string(out)
}

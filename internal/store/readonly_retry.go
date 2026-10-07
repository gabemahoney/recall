package store

// The connections of a read-only handle (readonly.go, "Reads that are
// retried").
//
// Every read-only handle (withReadOnlyDB, OpenReadOnly) is opened by
// openReadOnlyDB, whose connections wait out contention at the start of
// a read (readOnlyContentionCodes), as a read-write connection's busy
// handler does. SQLite starts a statement's read where it can meet
// contention: when the statement is prepared (a schema load) and at its
// first step. A prepare that fails on contention is tried again, and so
// is a query whose first step fails on it: the statement is reset and
// run again from the top (retryRead). That is safe because the
// connection cannot write (mode=ro, query_only) and the failed step
// returned no row. Once a query has returned a row (or its end) nothing
// is retried, so no caller, a streaming scan's callback included, ever
// sees a row twice; an error after that is returned as is. Exec is
// passed through: no read-only caller reads through it.
//
// Inside a transaction (BeginTx) a failure is retried only while the
// transaction is still open. SQLite rolls the transaction back on some
// failures of a step, an I/O error such as IOERR_LOCK among them; a read
// retried after that would run outside the transaction, on a snapshot
// of its own, while the caller still reads as if in its one snapshot,
// so that failure is returned. Any other contention leaves the
// transaction, and the snapshot it holds if it has started one, as they
// were, and the retried read reads them. A failed prepare never ends a
// transaction: the schema load reads in the transaction's snapshot or,
// before it has one, in a read of its own that it closes.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

// readOnlyContentionCodes are the SQLite result codes on which the
// start of a read on a read-only handle is retried (retryRead): lock
// contention (lockContentionCodes), and the codes a read-only
// connection gets, instead of waiting, while another connection builds
// or rewrites the WAL index. The driver maps the index read-only for
// it, so it can neither rebuild the index (READONLY_RECOVERY) nor set
// up its own use of it (READONLY_CANTINIT), and it reports the write
// lock it cannot take on an index another connection has not sized yet
// as IOERR_LOCK. A writer that crashed leaves READONLY_RECOVERY until a
// read-write connection opens the database: with none running, every
// read-only read fails, as it would anyway, but only after BusyTimeout.
var readOnlyContentionCodes = append([]error{
	sqlite3.READONLY_RECOVERY,
	sqlite3.READONLY_CANTINIT,
	sqlite3.IOERR_LOCK,
}, lockContentionCodes...)

// retryRead runs op, the start of a read on conn, retrying it as
// retryLocked does while it fails on read-only contention
// (readOnlyContentionCodes) and, when conn was in a transaction, the
// transaction is still open (see the file comment).
func retryRead(ctx context.Context, conn *sqlite3.Conn, op func() error) error {
	inTx := !conn.GetAutocommit()
	return retryLocked(ctx, func(err error) bool {
		return hasCode(err, readOnlyContentionCodes) && (!inTx || !conn.GetAutocommit())
	}, op)
}

// openReadOnlyDB opens dbPath read-only (readOnlyDSN) as a handle whose
// prepares and queries retry contention at the start of their read
// (see the file comment). The zero SQLite is the driver DriverName
// names; its connector is taken directly so the connections can be
// wrapped.
func openReadOnlyDB(dbPath string) (*sql.DB, error) {
	var d sqlite3driver.SQLite
	c, err := d.OpenConnector(readOnlyDSN(dbPath))
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(retryConnector{c}), nil
}

// sqliteConn, sqliteStmt and sqliteRows are the driver's connection,
// statement and rows as database/sql uses them; the wrappers below
// embed them, so every method they do not override is the driver's.
type sqliteConn interface {
	sqlite3driver.Conn
	driver.ConnPrepareContext
	driver.ConnBeginTx
	driver.ExecerContext
	driver.NamedValueChecker
}

type sqliteStmt interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
	driver.NamedValueChecker
}

type sqliteRows interface {
	driver.Rows
	driver.RowsColumnTypeDatabaseTypeName
	driver.RowsColumnTypeNullable
}

// driverTypeError reports a driver value that is not the type the
// wrappers expect. The driver is pinned, so only a driver change can
// cause it.
func driverTypeError(v any) error {
	return fmt.Errorf("store: unexpected sqlite driver type %T", v)
}

// retryConnector makes a read-only handle's connections.
type retryConnector struct{ driver.Connector }

func (c retryConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	sc, ok := conn.(sqliteConn)
	if !ok {
		_ = conn.Close() // unusable; the type error is the one returned
		return nil, driverTypeError(conn)
	}
	return retryConn{sc}, nil
}

// retryConn retries a prepare that fails on contention. database/sql
// prepares through PrepareContext only, the driver's conn having no
// QueryerContext.
type retryConn struct{ sqliteConn }

func (c retryConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	var s driver.Stmt
	err := retryRead(ctx, c.Raw(), func() error {
		var err error
		s, err = c.sqliteConn.PrepareContext(ctx, query)
		return err
	})
	if err != nil {
		return nil, err
	}
	ss, ok := s.(sqliteStmt)
	if !ok {
		_ = s.Close() // unusable; the type error is the one returned
		return nil, driverTypeError(s)
	}
	return retryStmt{sqliteStmt: ss, conn: c.Raw()}, nil
}

// retryStmt hands out rows that retry a first step failing on
// contention (retryRows). conn is the connection it was prepared on.
type retryStmt struct {
	sqliteStmt
	conn *sqlite3.Conn
}

func (s retryStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := s.query(ctx, args)
	if err != nil {
		return nil, err
	}
	return &retryRows{sqliteRows: rows, ctx: ctx, stmt: s, args: args}, nil
}

// query runs the statement with args. The driver binds them and steps
// nothing: the first step is the rows' first Next.
func (s retryStmt) query(ctx context.Context, args []driver.NamedValue) (sqliteRows, error) {
	rows, err := s.sqliteStmt.QueryContext(ctx, args)
	if err != nil {
		return nil, err
	}
	sr, ok := rows.(sqliteRows)
	if !ok {
		_ = rows.Close() // unusable; the type error is the one returned
		return nil, driverTypeError(rows)
	}
	return sr, nil
}

// retryRows retries the first Next only: while it fails on contention
// the read has not started and no row has been returned, so the
// statement is reset and run again. Later calls are the driver's.
type retryRows struct {
	sqliteRows
	ctx     context.Context
	stmt    retryStmt
	args    []driver.NamedValue
	started bool
}

func (r *retryRows) Next(dest []driver.Value) error {
	if r.started {
		return r.sqliteRows.Next(dest)
	}
	r.started = true
	again := false
	return retryRead(r.ctx, r.stmt.conn, func() error {
		if again {
			// Closing resets the statement; its error is the contention
			// being retried.
			_ = r.sqliteRows.Close()
			rows, err := r.stmt.query(r.ctx, r.args)
			if err != nil {
				return err
			}
			r.sqliteRows = rows
		}
		again = true
		return r.sqliteRows.Next(dest)
	})
}

package store

// Writable connections clear a completed operation's interrupt before close,
// so SQLite can checkpoint and remove the WAL when the last connection closes.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

func openWritableDB(dsn string) (*sql.DB, error) {
	var d sqlite3driver.SQLite
	c, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(writableConnector{c}), nil
}

// sqliteConn preserves the pinned driver's optional interfaces and Raw access
// when wrapped by writableConn or retryConn. It has no QueryerContext: queries
// use PrepareContext and the statement's QueryContext.
type sqliteConn interface {
	sqlite3driver.Conn
	driver.ConnPrepareContext
	driver.ConnBeginTx
	driver.ExecerContext
	driver.NamedValueChecker
}

// driverTypeError can only occur after an incompatible driver change.
func driverTypeError(v any) error {
	return fmt.Errorf("store: unexpected sqlite driver type %T", v)
}

type writableConnector struct{ driver.Connector }

func (c writableConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	sc, ok := conn.(sqliteConn)
	if !ok {
		return nil, errors.Join(driverTypeError(conn), conn.Close())
	}
	return writableConn{sc}, nil
}

type writableConn struct{ sqliteConn }

func (c writableConn) Close() error {
	raw := c.Raw()
	raw.SetInterrupt(context.Background())
	// Restoring the Go context does not clear SQLite's interrupt flag. Its
	// parser does, once no statement is active. An empty statement resets it
	// without reading data or invoking an authorizer. Otherwise the final
	// checkpoint can return INTERRUPT, which sqlite3_close silently ignores.
	// This must run per connection, including pool evictions and SQL-owned
	// rollback cleanup; resetting one borrowed connection cannot cover those.
	err := raw.Exec(`;`)
	if err != nil {
		err = fmt.Errorf("store: reset SQLite interrupt before close: %w", err)
	}
	return errors.Join(err, c.sqliteConn.Close())
}

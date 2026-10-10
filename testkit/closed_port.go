package testkit

import (
	"testing"

	"github.com/gabemahoney/recall/testkit/closedport"
)

// ReserveClosedPort returns a loopback port that stays closed until tb's
// cleanup runs: every connection to 127.0.0.1 on it is refused, and no
// bind on 127.0.0.1 or a wildcard address (by number or on :0) and no
// outgoing connection can take it. A bind on another loopback address
// (127.0.0.2, ::1) can share the port, but a connection to 127.0.0.1
// never reaches it. It calls closedport.Reserve, whose package doc says
// why a test needs this and how the port is held (b.zjo). In-package
// tests of a package testkit imports, which cannot import testkit, call
// closedport.Reserve directly.
func ReserveClosedPort(tb testing.TB) int {
	tb.Helper()
	return closedport.Reserve(tb)
}

package supervise

// Test-only exports for the external test package.

// SetProcNetTables replaces the socket table paths and returns their restore
// function. Call only from serial tests, with no concurrent ownership reads.
func SetProcNetTables(paths []string) (restore func()) {
	prev := procNetTables
	procNetTables = paths
	return func() { procNetTables = prev }
}

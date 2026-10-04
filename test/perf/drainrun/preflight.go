package drainrun

import "fmt"

// GB is the unit of every disk figure here: 2^30 bytes, the unit
// `df -h` reports in, so the numbers an operator compares agree.
const GB uint64 = 1 << 30

// The SR-16.5 pre-flight terms, counted with the test database (SR-20).
const (
	// FloorBytes is the free-space floor (Requirement B in
	// docs/architecture/engineering-best-practices.md).
	FloorBytes = 8 * GB
	// ProjectedDBBytes is the projected production database.
	ProjectedDBBytes = GB / 2
	// LogCapBytes is the supervisor's log cap.
	LogCapBytes = GB / 10
	// TestDBBaseBytes is the test database's fixed term, whatever the
	// backlog. See TestDBBytes.
	TestDBBaseBytes = 48 << 20
	// TestDBPerMessageBytes is the test database's term for each
	// message: its rows, full-text index entries, chunk and summary
	// rows. See TestDBBytes.
	TestDBPerMessageBytes = 8 << 10
	// TestDBBlockRows is the number of rows one vec0 block holds.
	TestDBBlockRows = 1024
	// TestDBBlockBytes is one vec0 block: 1,024 rows of 1,024-dimension
	// float32 vectors (4 MiB). See TestDBBytes.
	TestDBBlockBytes = TestDBBlockRows * 1024 * 4
	// TestDBWALFactor counts each vec0 block twice: once in the database
	// file and once in the write-ahead log, which can hold a copy of the
	// block until it is checkpointed. See TestDBBytes.
	TestDBWALFactor = 2
)

// WatchdogPercent is the disk-use level the disk watchdog alerts at.
// The pre-flight reports when the run's projected use would pass it;
// it does not refuse the run for it.
const WatchdogPercent = 70.0

// DiskStats is one free-space reading of a filesystem.
type DiskStats struct {
	// Free is the space available to this user, in bytes.
	Free uint64
	// Total is the filesystem size, in bytes. Zero when unknown.
	Total uint64
}

// PreFlight is the outcome of the disk pre-flight.
type PreFlight struct {
	// Path is the directory whose filesystem was measured: the state
	// directory's parent.
	Path string
	// Free and Total are the reading.
	Free, Total uint64
	// The required-space terms, in bytes.
	Floor, ProjectedDB, LogCap, TestDB uint64
	// Required is Floor + ProjectedDB + LogCap + TestDB.
	Required uint64
	// OK is Free >= Required.
	OK bool
	// ProjectedUsedPercent is the filesystem's use with the test
	// database added, or zero when Total is unknown.
	ProjectedUsedPercent float64
}

// TestDBBytes is the projected test database (database file plus
// write-ahead log) for a backlog of the given size. It is
// conservative: it must never project less than the run uses, since
// it protects the free-space floor.
//
// Storage grows in vec0 blocks. The embeddings vec0 table is
// partitioned by (source, conversation, kind) with two kinds, item and
// chunk, and vec0 reserves a whole block (TestDBBlockBytes, 4 MiB) for
// each 1,024 rows of a partition. A conversation of n messages has
// ceil(n / 1,024) item blocks and, since it never has more chunks than
// messages, at most ceil(n / 1,024) chunk blocks. The generator splits
// messages evenly, the first messages % conversations conversations
// taking one extra. So:
//
//	test database = 48 MiB
//	                + 8 KiB x messages
//	                + 2 x 4 MiB x 2 x sum over conversations of ceil(n / 1,024)
//
// in bytes, where n is the conversation's message count and the first
// 2 is the write-ahead-log factor (TestDBWALFactor). The default
// backlog (50,000 messages over 50 conversations, 1,000 each) projects
// 1,298,792,448 bytes (1.21 GB); 300 messages over 4 conversations
// 119,898,112 bytes (0.11 GB). Zero or negative messages contribute
// only the 48 MiB base; zero or negative conversations contribute no
// block term.
func TestDBBytes(messages, conversations int) uint64 {
	b := uint64(TestDBBaseBytes)
	if messages <= 0 {
		return b
	}
	b += TestDBPerMessageBytes * uint64(messages)
	if conversations <= 0 {
		return b
	}
	m, c := uint64(messages), uint64(conversations)
	q, r := m/c, m%c
	blocks := func(n uint64) uint64 { return (n + TestDBBlockRows - 1) / TestDBBlockRows }
	itemBlocks := r*blocks(q+1) + (c-r)*blocks(q)
	const kinds = 2 // item and chunk
	b += TestDBWALFactor * TestDBBlockBytes * kinds * itemBlocks
	return b
}

// CheckDisk evaluates the pre-flight for a reading of path's filesystem
// and a backlog of the given size. Pure: no I/O.
func CheckDisk(path string, d DiskStats, messages, conversations int) PreFlight {
	p := PreFlight{
		Path:        path,
		Free:        d.Free,
		Total:       d.Total,
		Floor:       FloorBytes,
		ProjectedDB: ProjectedDBBytes,
		LogCap:      LogCapBytes,
		TestDB:      TestDBBytes(messages, conversations),
	}
	p.Required = p.Floor + p.ProjectedDB + p.LogCap + p.TestDB
	p.OK = p.Free >= p.Required
	if p.Total > 0 && p.Total >= p.Free {
		used := p.Total - p.Free + p.TestDB
		p.ProjectedUsedPercent = 100 * float64(used) / float64(p.Total)
	}
	return p
}

// PassesWatchdog reports whether the run's projected use stays at or
// below WatchdogPercent (true when Total is unknown).
func (p PreFlight) PassesWatchdog() bool {
	return p.ProjectedUsedPercent <= WatchdogPercent
}

// arithmetic renders the required-space sum.
func (p PreFlight) arithmetic() string {
	return fmt.Sprintf("free %s (%d bytes) on %s; required %s (%d bytes) = floor %s + projected database %s + log cap %s + test database %s",
		gb(p.Free), p.Free, p.Path, gb(p.Required), p.Required,
		gb(p.Floor), gb(p.ProjectedDB), gb(p.LogCap), gb(p.TestDB))
}

// PendingLine is the fixed verdict line printed when the pre-flight
// fails. It always starts with "pending: disk: ".
func (p PreFlight) PendingLine() string {
	return "pending: disk: " + p.arithmetic()
}

// Line is the pre-flight's report line: PendingLine when it failed,
// otherwise "pre-flight: ok: " and the same arithmetic.
func (p PreFlight) Line() string {
	if !p.OK {
		return p.PendingLine()
	}
	return "pre-flight: ok: " + p.arithmetic()
}

// WatchdogLine reports the projected use against the watchdog level,
// or "" when Total is unknown.
func (p PreFlight) WatchdogLine() string {
	if p.Total == 0 {
		return ""
	}
	if p.PassesWatchdog() {
		return "pre-flight: " + p.watchdogText()
	}
	return "warning: watchdog: " + p.watchdogText()
}

// watchdogStatus is WatchdogLine for the summary's "watchdog" key:
// "ok: " or "warning: " and the same text, or "" when Total is unknown.
func (p PreFlight) watchdogStatus() string {
	if p.Total == 0 {
		return ""
	}
	if p.PassesWatchdog() {
		return "ok: " + p.watchdogText()
	}
	return "warning: " + p.watchdogText()
}

// watchdogText renders the projected use against the watchdog level.
func (p PreFlight) watchdogText() string {
	if p.PassesWatchdog() {
		return fmt.Sprintf("projected disk use with the test database %.1f%% of %s (watchdog alerts above %.0f%%)",
			p.ProjectedUsedPercent, gb(p.Total), WatchdogPercent)
	}
	return fmt.Sprintf("projected disk use with the test database %.1f%% of %s is above %.0f%%",
		p.ProjectedUsedPercent, gb(p.Total), WatchdogPercent)
}

// gb renders bytes in GB with two decimals.
func gb(b uint64) string {
	return fmt.Sprintf("%.2f GB", float64(b)/float64(GB))
}

// Package exposure is the operator's secrets-exposure check behind
// `recall secrets check-exposure` (Plan open question B; SR-15.2,
// SR-16.7). cmd/recall binds the command, loads the secrets file and
// produces the two status surfaces' output; everything else lives here.
//
// # What it does
//
// Given a matcher over every non-empty value of the secrets file
// (config.SecretMatcher), Check searches a fixed list of recall-owned
// locations and returns one Result per location, in report order: the
// location's match count, or "not searched" with a fixed reason. A
// location that cannot be identified or read is never reported as 0.
// The report is clean (Clean) only when every location was searched and
// every count is 0.
//
// # Locations (report order)
//
//   - Logs: each recall log writer's files, the live file and every
//     rotated generation (<writer>.log and <writer>.log.<n>). The
//     supervisor's and the children's writers are looked for in every
//     log directory recall may have used: log_dir from supervisor.yaml,
//     the running supervisor's log directory from its control record,
//     and the default log directory inside the state directory. The
//     respawn loop's log is in the control directory. Only files with
//     those names are opened, so a log_dir shared with other programs
//     is never read beyond recall's own files.
//   - The query_log, query_results, topic_query_log and invocation_log
//     tables of the state directory's database, opened read-only through core.
//   - Status output on the CLI and over MCP, undeclared and as admin,
//     produced by the caller (Options.Status).
//   - The arguments and environment of the respawn loop, the supervisor
//     and each child (serve, the embedder, the chunker), found only
//     through recall-owned state (internal/supervise procread.go).
//
// # Never a value
//
// Nothing here holds a secret value: the matcher only counts. Results,
// reasons and errors carry no value and no file content, and nothing is
// logged or written. Files and databases are opened read-only; processes
// are only read.
package exposure

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"syscall"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/supervise"
)

// Location names one searched place. Its text starts the report line.
type Location string

// The locations, in report order (Locations).
const (
	LocationSupervisorLog = Location("supervisor log")
	LocationServeLog      = Location("serve log")
	LocationEmbedderLog   = Location("embedder log")
	LocationChunkerLog    = Location("chunker log")
	LocationLoopLog       = Location("respawn loop log")

	LocationQueryLog      = Location(core.LogTableQueryLog)
	LocationQueryResults  = Location(core.LogTableQueryResults)
	LocationTopicQueryLog = Location(core.LogTableTopicQueryLog)
	LocationInvocationLog = Location(core.LogTableInvocationLog)

	LocationCLIStatus      = Location("CLI status, undeclared")
	LocationCLIStatusAdmin = Location("CLI status, as admin")
	LocationMCPStatus      = Location("MCP status, undeclared")
	LocationMCPStatusAdmin = Location("MCP status, as admin")

	LocationLoopArgs       = Location("respawn loop arguments")
	LocationLoopEnv        = Location("respawn loop environment")
	LocationSupervisorArgs = Location("supervisor arguments")
	LocationSupervisorEnv  = Location("supervisor environment")
	LocationServeArgs      = Location("serve arguments")
	LocationServeEnv       = Location("serve environment")
	LocationEmbedderArgs   = Location("embedder arguments")
	LocationEmbedderEnv    = Location("embedder environment")
	LocationChunkerArgs    = Location("chunker arguments")
	LocationChunkerEnv     = Location("chunker environment")
)

// Locations returns every location in report order. Check returns
// exactly one Result per location, in this order.
func Locations() []Location {
	return []Location{
		LocationSupervisorLog, LocationServeLog, LocationEmbedderLog, LocationChunkerLog, LocationLoopLog,
		LocationQueryLog, LocationQueryResults, LocationTopicQueryLog, LocationInvocationLog,
		LocationCLIStatus, LocationCLIStatusAdmin, LocationMCPStatus, LocationMCPStatusAdmin,
		LocationLoopArgs, LocationLoopEnv,
		LocationSupervisorArgs, LocationSupervisorEnv,
		LocationServeArgs, LocationServeEnv,
		LocationEmbedderArgs, LocationEmbedderEnv,
		LocationChunkerArgs, LocationChunkerEnv,
	}
}

// NotSearched is the report text of a location that was not searched.
const NotSearched = "not searched"

// Fixed "not searched" reasons. None names a path, a PID or a value.
const (
	// ReasonNoLogDir: none of the directories the writer's log can be in
	// exists.
	ReasonNoLogDir = "no recall log directory exists"

	// ReasonLogUnreadable: a log directory or one of the writer's log
	// files cannot be read.
	ReasonLogUnreadable = "a log directory or log file cannot be read"

	// ReasonNoDatabase: the state directory holds no database file.
	ReasonNoDatabase = "the state directory holds no database"

	// ReasonTableMissing: the database has no such table.
	ReasonTableMissing = "the table is not in the database"

	// ReasonDatabaseUnreadable: the database cannot be opened or read.
	ReasonDatabaseUnreadable = "the database cannot be read"

	// ReasonStatusFailed: the CLI status output could not be produced.
	ReasonStatusFailed = "status output could not be produced"

	// ReasonAdminNotEnabled: the "as admin" status needs the admin
	// secret, and the secrets file holds none that enables admin
	// (absent or insecure).
	ReasonAdminNotEnabled = "admin is not enabled: the admin secret is absent or insecure"

	// ReasonNoSupervisorConfig: supervisor.yaml cannot be loaded, so the
	// MCP port is unknown.
	ReasonNoSupervisorConfig = "the supervisor config cannot be loaded, so the MCP port is unknown"

	// ReasonMCPUnreachable: nothing answered MCP on the configured port.
	ReasonMCPUnreachable = "serve did not answer MCP on the configured port"

	// ReasonMCPStatusFailed: the status tool call over MCP failed.
	ReasonMCPStatusFailed = "the status call over MCP failed"

	// ReasonNoControlRecord: no supervisor control record exists, so no
	// supervisor is known.
	ReasonNoControlRecord = "no supervisor control record exists"

	// ReasonControlRecordUnreadable: the control record cannot be read.
	ReasonControlRecordUnreadable = "the supervisor control record cannot be read"

	// ReasonNotRunning: the recorded process is not alive with its
	// recorded start identity.
	ReasonNotRunning = "the recorded process is not running"

	// ReasonNoSupervisorForLoop: the respawn loop is found through the
	// running supervisor, and none is running.
	ReasonNoSupervisorForLoop = "no running supervisor to find the respawn loop through"

	// ReasonNotUnderLoop: the supervisor's parent does not hold the
	// respawn loop's lock (or its descriptors cannot be read).
	ReasonNotUnderLoop = "the supervisor's parent does not hold the respawn loop's lock"

	// ReasonNoSupervisorState: no supervisor state is recorded in the
	// supervised state directory.
	ReasonNoSupervisorState = "no supervisor state is recorded"

	// ReasonSupervisorStateUnreadable: the supervisor state cannot be
	// read or is corrupt.
	ReasonSupervisorStateUnreadable = "the supervisor state cannot be read"

	// ReasonChildNotRecorded: the supervisor state records no process
	// for the child.
	ReasonChildNotRecorded = "no process is recorded for this child"

	// ReasonProcessUnreadable: the process's arguments or environment
	// cannot be read.
	ReasonProcessUnreadable = "the process's arguments or environment cannot be read"
)

// Result is one location's outcome.
type Result struct {
	// Location is the searched place.
	Location Location

	// Searched is true when the whole location was searched; Count is
	// then its match count.
	Searched bool
	Count    int

	// Reason is the fixed reason the location was not searched; empty
	// when Searched.
	Reason string
}

// Line returns the report line: "<location>: <count>" or
// "<location>: not searched (<reason>)".
func (r Result) Line() string {
	if r.Searched {
		return string(r.Location) + ": " + strconv.Itoa(r.Count)
	}
	return string(r.Location) + ": " + NotSearched + " (" + r.Reason + ")"
}

// Clean reports whether every location was searched and every count is
// 0: the only outcome the command exits 0 on.
func Clean(results []Result) bool {
	for _, r := range results {
		if !r.Searched || r.Count != 0 {
			return false
		}
	}
	return true
}

// StatusSurface is one of the two status surfaces.
type StatusSurface int

// The status surfaces.
const (
	StatusCLI StatusSurface = iota + 1
	StatusMCP
)

// StatusOutput is one status run's output as the caller produced it:
// every byte the surface emitted (Output), or the fixed reason it could
// not be produced (Reason non-empty).
type StatusOutput struct {
	Output []byte
	Reason string
}

// Options is Check's input.
type Options struct {
	// Matcher counts the secrets file's values. Required.
	Matcher *config.SecretMatcher

	// StateDir is the state directory whose database and default log
	// directory are searched, and whose supervisor state locates the
	// children when the control record names none.
	StateDir string

	// ConfigLogDir is log_dir from supervisor.yaml; empty when the
	// config could not be loaded.
	ConfigLogDir string

	// ControlDir is the supervisor's control directory; empty when it
	// cannot be resolved (its locations are then not searched).
	ControlDir string

	// Status produces one status run: on surface, undeclared or (admin
	// set) as the admin. Nil reports every status location with
	// ReasonStatusFailed.
	Status func(ctx context.Context, surface StatusSurface, admin bool) StatusOutput
}

// Check searches every location (see the package comment) and returns
// one Result per location, in Locations order.
func Check(ctx context.Context, opts Options) []Result {
	m := opts.Matcher
	rec, recErr := readControlRecord(opts.ControlDir)

	logDirs := uniqueDirs(opts.ConfigLogDir, recordField(rec, recErr, func(r supervise.ControlRecord) string { return r.LogDir }),
		filepath.Join(opts.StateDir, config.DefaultSupervisorLogDirName))

	var out []Result
	for _, w := range []struct {
		loc    Location
		writer string
		dirs   []string
	}{
		{LocationSupervisorLog, supervise.LogWriterSupervisor, logDirs},
		{LocationServeLog, supervise.LogWriterServe, logDirs},
		{LocationEmbedderLog, supervise.LogWriterEmbedder, logDirs},
		{LocationChunkerLog, supervise.LogWriterChunker, logDirs},
		{LocationLoopLog, supervise.LogWriterLoop, []string{opts.ControlDir}},
	} {
		out = append(out, searchLogs(m, w.loc, w.writer, w.dirs))
	}

	for _, table := range core.LogTables() {
		out = append(out, searchTable(ctx, m, opts.StateDir, table))
	}

	for _, s := range []struct {
		loc     Location
		surface StatusSurface
		admin   bool
	}{
		{LocationCLIStatus, StatusCLI, false},
		{LocationCLIStatusAdmin, StatusCLI, true},
		{LocationMCPStatus, StatusMCP, false},
		{LocationMCPStatusAdmin, StatusMCP, true},
	} {
		out = append(out, searchStatus(ctx, m, s.loc, opts.Status, s.surface, s.admin))
	}

	out = append(out, searchProcesses(m, opts, rec, recErr)...)
	return out
}

// readControlRecord reads the control record in controlDir; an empty
// controlDir (unresolvable) has none.
func readControlRecord(controlDir string) (supervise.ControlRecord, error) {
	if controlDir == "" {
		return supervise.ControlRecord{}, fs.ErrNotExist
	}
	return supervise.ReadControlRecord(controlDir)
}

// recordField returns f(rec) when the control record was read, else "".
func recordField(rec supervise.ControlRecord, err error, f func(supervise.ControlRecord) string) string {
	if err != nil {
		return ""
	}
	return f(rec)
}

// uniqueDirs returns the non-empty dirs, absolute, cleaned and with
// links resolved where possible, without duplicates, in order.
func uniqueDirs(dirs ...string) []string {
	seen := map[string]bool{}
	var out []string
	for _, d := range dirs {
		if d == "" {
			continue
		}
		if abs, err := filepath.Abs(d); err == nil {
			d = abs
		}
		if resolved, err := filepath.EvalSymlinks(d); err == nil {
			d = resolved
		}
		d = filepath.Clean(d)
		if !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	return out
}

// searchLogs counts matches in writer's files (<writer>.log and
// <writer>.log.<n>) across dirs. A missing directory holds nothing; when
// none of dirs exists the location is not searched.
func searchLogs(m *config.SecretMatcher, loc Location, writer string, dirs []string) Result {
	name := regexp.MustCompile(`^` + regexp.QuoteMeta(supervise.LogFileName(writer)) + `(\.[0-9]+)?$`)
	var seen []os.FileInfo
	anyDir := false
	total := 0
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return notSearched(loc, ReasonLogUnreadable)
		}
		anyDir = true
		for _, e := range entries {
			if !name.MatchString(e.Name()) || !e.Type().IsRegular() {
				continue
			}
			n, fi, err := countFile(m, filepath.Join(dir, e.Name()))
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue // rotated away since the listing
				}
				return notSearched(loc, ReasonLogUnreadable)
			}
			if sameAsAny(fi, seen) {
				continue
			}
			seen = append(seen, fi)
			total += n
		}
	}
	if !anyDir {
		return notSearched(loc, ReasonNoLogDir)
	}
	return searched(loc, total)
}

// noFollow opens a log file without following a final link.
const noFollow = syscall.O_NOFOLLOW

// countFile counts the matches in the regular file at path, opened
// read-only without following a final link.
func countFile(m *config.SecretMatcher, path string) (int, os.FileInfo, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|noFollow, 0)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return 0, nil, err
	}
	if !fi.Mode().IsRegular() {
		return 0, nil, fmt.Errorf("%s is not a regular file", path)
	}
	n, err := m.CountReader(f)
	return n, fi, err
}

// sameAsAny reports whether fi is the same file as one of seen.
func sameAsAny(fi os.FileInfo, seen []os.FileInfo) bool {
	for _, s := range seen {
		if os.SameFile(fi, s) {
			return true
		}
	}
	return false
}

// searchTable counts the matches in every cell of table.
func searchTable(ctx context.Context, m *config.SecretMatcher, stateDir, table string) Result {
	loc := Location(table)
	total := 0
	err := core.ScanLogTableStateDir(ctx, stateDir, table, func(cell []byte) {
		total += m.Count(cell)
	})
	switch {
	case err == nil:
		return searched(loc, total)
	case errors.Is(err, core.ErrNoDatabase):
		return notSearched(loc, ReasonNoDatabase)
	case errors.Is(err, core.ErrTableMissing):
		return notSearched(loc, ReasonTableMissing)
	default:
		return notSearched(loc, ReasonDatabaseUnreadable)
	}
}

// searchStatus counts the matches in one status run's output.
func searchStatus(ctx context.Context, m *config.SecretMatcher, loc Location,
	status func(context.Context, StatusSurface, bool) StatusOutput, surface StatusSurface, admin bool) Result {
	if status == nil {
		return notSearched(loc, ReasonStatusFailed)
	}
	got := status(ctx, surface, admin)
	if got.Reason != "" {
		return notSearched(loc, got.Reason)
	}
	return searched(loc, m.Count(got.Output))
}

// searchProcesses searches the arguments and environment of the
// respawn loop, the supervisor and each child, in that order.
func searchProcesses(m *config.SecretMatcher, opts Options, rec supervise.ControlRecord, recErr error) []Result {
	pair := func(args, env Location, ref supervise.ProcessRef, reason string) []Result {
		if reason != "" {
			return []Result{notSearched(args, reason), notSearched(env, reason)}
		}
		return []Result{
			searchProcess(m, args, ref, supervise.ReadProcessArgs),
			searchProcess(m, env, ref, supervise.ReadProcessEnviron),
		}
	}

	// The supervisor, from the control record.
	var supRef supervise.ProcessRef
	supReason := ""
	switch {
	case errors.Is(recErr, fs.ErrNotExist):
		supReason = ReasonNoControlRecord
	case recErr != nil:
		supReason = ReasonControlRecordUnreadable
	default:
		supRef = supervise.ProcessRef{PID: rec.SupervisorPID, Identity: rec.StartIdentity}
	}

	// The respawn loop, as the supervisor's parent holding the loop lock.
	var loopRef supervise.ProcessRef
	loopReason := ""
	if supReason != "" {
		loopReason = ReasonNoSupervisorForLoop
	} else {
		ref, err := supervise.RespawnLoopOf(supRef, opts.ControlDir)
		switch {
		case errors.Is(err, supervise.ErrProcessNotRunning):
			loopReason = ReasonNoSupervisorForLoop
		case err != nil:
			loopReason = ReasonNotUnderLoop
		default:
			loopRef = ref
		}
	}

	out := pair(LocationLoopArgs, LocationLoopEnv, loopRef, loopReason)
	out = append(out, pair(LocationSupervisorArgs, LocationSupervisorEnv, supRef, supReason)...)

	// The children, from the supervised state directory's state: the
	// running supervisor's directory when the control record names one.
	stateDir := opts.StateDir
	if recErr == nil && rec.StateDir != "" {
		stateDir = rec.StateDir
	}
	state, stateErr := supervise.ReadState(stateDir)
	for _, c := range []struct {
		name      string
		args, env Location
	}{
		{supervise.ChildServe, LocationServeArgs, LocationServeEnv},
		{supervise.ChildEmbedder, LocationEmbedderArgs, LocationEmbedderEnv},
		{supervise.ChildChunker, LocationChunkerArgs, LocationChunkerEnv},
	} {
		var ref supervise.ProcessRef
		reason := ""
		switch {
		case errors.Is(stateErr, supervise.ErrStateMissing):
			reason = ReasonNoSupervisorState
		case stateErr != nil:
			reason = ReasonSupervisorStateUnreadable
		default:
			child, ok := state.Children[c.name]
			if !ok || child.PID <= 0 || child.StartIdentity == "" {
				reason = ReasonChildNotRecorded
			} else {
				ref = supervise.ProcessRef{PID: child.PID, Identity: child.StartIdentity}
			}
		}
		out = append(out, pair(c.args, c.env, ref, reason)...)
	}
	return out
}

// searchProcess counts the matches in one read of a recorded process.
func searchProcess(m *config.SecretMatcher, loc Location, ref supervise.ProcessRef,
	read func(supervise.ProcessRef) ([]byte, error)) Result {
	data, err := read(ref)
	switch {
	case err == nil:
		return searched(loc, m.Count(data))
	case errors.Is(err, supervise.ErrProcessNotRunning):
		return notSearched(loc, ReasonNotRunning)
	default:
		return notSearched(loc, ReasonProcessUnreadable)
	}
}

// searched is a searched location's result.
func searched(loc Location, count int) Result {
	return Result{Location: loc, Searched: true, Count: count}
}

// notSearched is an unsearched location's result.
func notSearched(loc Location, reason string) Result {
	return Result{Location: loc, Reason: reason}
}

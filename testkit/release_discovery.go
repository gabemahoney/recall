package testkit

// Release-tier query-file discovery (Epic E16 / t3.o7w.yr.qt.3y).
//
// The release suite must produce ONE named subtest per .jsonl entry
// file under testkit/testdata/queries/ (recursively, including every
// category subdirectory). Discovery lives in an UNTAGGED file so a unit
// test can drive the same walk against the shipped embedded FS and
// prove it agrees with an on-disk enumeration — a fixture drop that
// forgot to rebuild the embed would surface as a discovery gap here
// rather than a silent zero-length suite.
//
// The walk is intentionally minimal:
//
//   - deterministic alphabetical (fs.WalkDir + sort.Strings for
//     belt-and-braces even on filesystems whose readdir order is
//     stable);
//   - `.jsonl` filter (COVERAGE.md and any future non-.jsonl doc file
//     are skipped);
//   - operates on any fs.FS so the exported release-suite driver
//     enumerates the embedded set while the sanity-count subtest can
//     enumerate the on-disk tree via os.DirFS and diff the two.

import (
	"fmt"
	"io/fs"
	"sort"
	"strings"
)

// ListQueryFilesFS returns every .jsonl file path under root in the
// given fs.FS, in stable alphabetical order. Paths are returned relative
// to fsys (fs.WalkDir semantics) — no leading slash, forward slashes on
// every platform. Non-.jsonl files (COVERAGE.md, future docs) are
// skipped; directories are not returned.
//
// A read error at any level is surfaced verbatim so a corrupt embed or
// a missing directory fails loud rather than reporting an empty set.
func ListQueryFilesFS(fsys fs.FS, root string) ([]string, error) {
	var files []string
	err := fs.WalkDir(fsys, root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("walk %s: %w", p, err)
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".jsonl") {
			return nil
		}
		files = append(files, p)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

// ListEmbeddedQueryFiles is ListQueryFilesFS bound to the package's
// embedded query fixtures. Callers use this to discover the shipped
// entry files without knowing the //go:embed root path.
func ListEmbeddedQueryFiles() ([]string, error) {
	return ListQueryFilesFS(queriesFS, queriesDir)
}

// QueryFilesEmbedRoot is the //go:embed prefix ListEmbeddedQueryFiles
// returns paths relative to. Exposed so a caller (e.g. the release
// suite's sanity subtest) that wants to strip the prefix does not have
// to know the internal spelling.
const QueryFilesEmbedRoot = queriesDir

// Package sqlitewasm embeds SQLite 3.47.0 with sqlite-vec v0.1.6, a schema
// hash-table fix and a Topic scorer that counts phrase occurrences directly.
// build/rebuild.py reproduces the bundle from pinned upstream C sources.
package sqlitewasm

import (
	_ "embed"

	// Initialize the upstream bundle first, including when another package
	// imports its vector serialization helpers, then select our rebuilt one.
	_ "github.com/asg017/sqlite-vec-go-bindings/ncruces"
	"github.com/ncruces/go-sqlite3"
)

//go:embed sqlite3.wasm
var binary []byte

func init() {
	sqlite3.Binary = binary
}

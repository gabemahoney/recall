package store

import (
	"errors"
	"os"
	"syscall"

	"github.com/ncruces/go-sqlite3/vfs"
)

const readOnlyVFSName = "recall-readonly"

func init() {
	vfs.Register(readOnlyVFSName, readOnlyWALVFS{vfs.Find("").(vfs.VFSFilename)})
}

// SQLite asks its VFS to open a WAL read-write even for a mode=ro database.
// ncruces v0.20.0's OS VFS returns a permission error without the read-only
// fallback SQLite's native OS VFS supplies. Supply that fallback only for WAL
// files on read-only connections, retaining the driver's files, locks and
// shared-memory implementation. In particular, this is not an immutable read.
type readOnlyWALVFS struct {
	vfs.VFSFilename
}

func (v readOnlyWALVFS) OpenFilename(name *vfs.Filename, flags vfs.OpenFlag) (vfs.File, vfs.OpenFlag, error) {
	f, actual, err := v.VFSFilename.OpenFilename(name, flags)
	if flags&vfs.OPEN_WAL != 0 && (errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EROFS)) {
		flags = flags&^(vfs.OPEN_READWRITE|vfs.OPEN_CREATE|vfs.OPEN_EXCLUSIVE) | vfs.OPEN_READONLY
		return v.VFSFilename.OpenFilename(name, flags)
	}
	return f, actual, err
}

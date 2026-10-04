//go:build linux || darwin

package drainrun

import (
	"fmt"
	"syscall"
)

// StatfsUsage reads path's filesystem with statfs(2): Free is the space
// available to an unprivileged user (f_bavail), Total the filesystem
// size (f_blocks). It is Config.DiskUsage's default.
func StatfsUsage(path string) (DiskStats, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return DiskStats{}, fmt.Errorf("statfs %s: %w", path, err)
	}
	bsize := uint64(st.Bsize)
	return DiskStats{Free: uint64(st.Bavail) * bsize, Total: uint64(st.Blocks) * bsize}, nil
}

package testkit

import (
	"os"
	"syscall"
)

// WriteExecutable writes content to path with mode perm, exactly as
// os.WriteFile does, but opens, writes and closes the file while holding
// syscall.ForkLock for reading. Use it for every file a test writes and
// then executes (a stand-in binary or script), so the exec never fails
// with ETXTBSY ("text file busy").
//
// Why: Go opens files close-on-exec, but a fork copies every open
// descriptor into the child, which holds it until the child execs. If a
// parallel test forks while the write descriptor is open, the file stays
// open for writing in that child, and exec of the file fails until the
// child execs or exits (golang/go#22315). Every fork in this process holds
// ForkLock for writing, so holding it for reading from open to close
// keeps all of them out of that window. Other processes cannot inherit
// this process's descriptors.
func WriteExecutable(path string, content []byte, perm os.FileMode) error {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	return os.WriteFile(path, content, perm)
}

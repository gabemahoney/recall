package testkit

// runtime_lib_dir stand-ins (SR-3.5).
//
// Scope. embedder.runtime_lib_dir names a directory of CUDA runtime
// libraries that must not directly hold a libcuda.so* entry (the driver
// library has to come from the host's driver); one inside a subdirectory
// (the toolkit's stubs/) is fine. WriteRuntimeLibDir lays out a
// test-owned directory in one of the shapes the loader must tell apart.
// Every file is an empty stand-in: nothing here is a real library, and
// nothing is loaded.
//
// Cleanup owner: the directory lives under tb.TempDir(), which the testing
// package removes when the test ends.

import (
	"os"
	"path/filepath"
	"testing"
)

// Stand-in entry names.
const (
	// RuntimeLibDirStandInName is the directory WriteRuntimeLibDir
	// creates inside its test-owned temp dir.
	RuntimeLibDirStandInName = "cuda-runtime"

	// RuntimeLibDirLibcudaBareName and RuntimeLibDirLibcudaVersionedName
	// are the driver library's unversioned and versioned names.
	RuntimeLibDirLibcudaBareName      = "libcuda.so"
	RuntimeLibDirLibcudaVersionedName = "libcuda.so.1"

	// RuntimeLibDirSubdirName is the subdirectory the subdir layout puts
	// its libcuda stand-ins in.
	RuntimeLibDirSubdirName = "stubs"

	// RuntimeLibDirCudartName and RuntimeLibDirCublasName are runtime
	// libraries that may sit directly in the directory. The first shares
	// the "libcuda" stem without being libcuda.so*.
	RuntimeLibDirCudartName = "libcudart.so.12"
	RuntimeLibDirCublasName = "libcublas.so.12"
)

// runtimeLibStandInPerm is the mode of every stand-in file.
const runtimeLibStandInPerm os.FileMode = 0o644

// RuntimeLibDirLayout is one shape of a runtime_lib_dir stand-in.
type RuntimeLibDirLayout int

const (
	// RuntimeLibDirLibcudaBare holds the runtime libraries and libcuda.so
	// directly: refused.
	RuntimeLibDirLibcudaBare RuntimeLibDirLayout = iota + 1

	// RuntimeLibDirLibcudaVersioned holds the runtime libraries and
	// libcuda.so.1 directly: refused.
	RuntimeLibDirLibcudaVersioned

	// RuntimeLibDirLibcudaInSubdir holds the runtime libraries directly
	// and both libcuda names only inside RuntimeLibDirSubdirName:
	// accepted.
	RuntimeLibDirLibcudaInSubdir

	// RuntimeLibDirOtherLibsOnly holds only the runtime libraries, no
	// libcuda anywhere: accepted.
	RuntimeLibDirOtherLibsOnly
)

// runtimeLibDirLayouts lists, per layout, the files to create, relative
// to the directory.
var runtimeLibDirLayouts = map[RuntimeLibDirLayout][]string{
	RuntimeLibDirLibcudaBare:      {RuntimeLibDirCudartName, RuntimeLibDirCublasName, RuntimeLibDirLibcudaBareName},
	RuntimeLibDirLibcudaVersioned: {RuntimeLibDirCudartName, RuntimeLibDirCublasName, RuntimeLibDirLibcudaVersionedName},
	RuntimeLibDirLibcudaInSubdir: {
		RuntimeLibDirCudartName,
		RuntimeLibDirCublasName,
		filepath.Join(RuntimeLibDirSubdirName, RuntimeLibDirLibcudaBareName),
		filepath.Join(RuntimeLibDirSubdirName, RuntimeLibDirLibcudaVersionedName),
	},
	RuntimeLibDirOtherLibsOnly: {RuntimeLibDirCudartName, RuntimeLibDirCublasName},
}

// WriteRuntimeLibDir creates a stand-in runtime_lib_dir with the given
// layout in a fresh tb.TempDir() and returns its absolute path. It fails
// the test on any write error or an unknown layout.
func WriteRuntimeLibDir(tb testing.TB, layout RuntimeLibDirLayout) string {
	tb.Helper()
	return writeRuntimeLibDir(tb, filepath.Join(tb.TempDir(), RuntimeLibDirStandInName), layout)
}

// writeRuntimeLibDir lays out dir (created, with any missing parents).
func writeRuntimeLibDir(tb testing.TB, dir string, layout RuntimeLibDirLayout) string {
	tb.Helper()
	files, ok := runtimeLibDirLayouts[layout]
	if !ok {
		tb.Fatalf("testkit.WriteRuntimeLibDir: unknown layout %d", int(layout))
	}
	for _, rel := range files {
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			tb.Fatalf("testkit.WriteRuntimeLibDir: %v", err)
		}
		if err := os.WriteFile(path, nil, runtimeLibStandInPerm); err != nil {
			tb.Fatalf("testkit.WriteRuntimeLibDir: %v", err)
		}
	}
	return dir
}

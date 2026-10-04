//go:build !linux && !darwin

package drainrun

import "errors"

// StatfsUsage is unsupported on this platform; the pre-flight then
// fails closed. Tests inject Config.DiskUsage instead.
func StatfsUsage(path string) (DiskStats, error) {
	return DiskStats{}, errors.New("free-space reading is not supported on this platform")
}

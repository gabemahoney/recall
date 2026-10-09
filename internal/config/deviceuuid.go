package config

// The GPU and MIG device UUID grammar, kept in one place (SR-3.5, SR-16.3).
//
// `nvidia-smi -L` names each GPU by a UUID of the form GPU-<uuid> and each
// MIG device by MIG-<uuid>, where <uuid> is the canonical 8-4-4-4-12
// hexadecimal form. The supervisor config's embedder.device and
// chunker.device overrides must have one of these forms, and the
// embedder's and the chunker's device picks read the same forms out of the
// listing: all use DeviceUUIDPattern.

import "regexp"

// DeviceUUIDPattern is the regular expression (RE2 syntax, unanchored) for
// one GPU or MIG device UUID. Hex digits match in either case.
const DeviceUUIDPattern = `(?:GPU|MIG)-[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}`

var deviceUUIDExact = regexp.MustCompile(`^` + DeviceUUIDPattern + `$`)

// IsDeviceUUID reports whether s is exactly one GPU or MIG device UUID.
func IsDeviceUUID(s string) bool {
	return deviceUUIDExact.MatchString(s)
}

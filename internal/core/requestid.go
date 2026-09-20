package core

// Request-id minting (SR-2.1). Each fresh query mints an RFC 4122
// version-4 UUID in canonical lowercase 8-4-4-4-12 form so the id can
// ride the cursor (SR-2.2) and stamp refusals (SR-2.3), independent of
// any logging or config state.
//
// # Why hand-rolled
//
// The repo is deliberately stdlib-lean and carries no UUID dependency.
// A v4 UUID is 16 crypto-random bytes with two fixed bit-fields, so the
// generator is a dozen lines on crypto/rand rather than a new module in
// go.mod. core is the ONLY minting point (SRD terminology pin), so the
// helper is unexported.
//
// # rand-failure handling
//
// newRequestID PANICS on a crypto/rand read failure rather than
// returning an error. crypto/rand.Read on a supported platform only
// fails when the OS entropy source is unavailable — a non-recoverable
// environmental fault, not a condition a query caller can meaningfully
// handle or retry. Panicking keeps the helper a pure string producer
// (no error return threaded through every mint site inside QueryPage)
// and matches the stdlib-adjacent convention (e.g. google/uuid's New).
// The failure is so far outside normal operation that surfacing it as a
// query error would only obscure the real (OS-level) fault.

import (
	"crypto/rand"
	"encoding/hex"
)

// newRequestID returns a canonical lowercase RFC 4122 version-4 UUID
// (8-4-4-4-12 hex) sourced from crypto/rand. Panics on a crypto/rand
// read failure — see the file-level rand-failure note.
func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("core.newRequestID: crypto/rand read failed: " + err.Error())
	}
	// Version 4: high nibble of byte 6 is 0100.
	b[6] = (b[6] & 0x0f) | 0x40
	// RFC 4122 variant: two high bits of byte 8 are 10.
	b[8] = (b[8] & 0x3f) | 0x80

	var buf [36]byte
	hex.Encode(buf[0:8], b[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], b[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], b[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], b[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], b[10:16])
	return string(buf[:])
}

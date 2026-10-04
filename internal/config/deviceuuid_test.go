package config_test

// Tests: the GPU and MIG device UUID grammar (IsDeviceUUID,
// DeviceUUIDPattern) on its own, at the edges the supervisor config's
// device variants do not reach: prefix spelling, group lengths, non-hex
// digits and surrounding text. Every UUID is built from the testkit
// placeholders; none is a real device's.
//
// Not covered here: embedder.device in a config file (the supervisor
// config tests) and reading devices out of an `nvidia-smi -L` listing
// (the device-pick tests).

import (
	"regexp"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

func TestIsDeviceUUID(t *testing.T) {
	gpu, mig := testkit.SupervisorFixtureGPUDevice, testkit.SupervisorFixtureMIGDevice
	gpuBody := strings.TrimPrefix(gpu, "GPU-")
	migBody := strings.TrimPrefix(mig, "MIG-")
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{"GPU form", gpu, true},
		{"GPU form, lower-case hex", "GPU-" + strings.ToLower(migBody), true},
		{"MIG form, upper-case hex", mig, true},
		{"mixed-case hex", "MIG-" + strings.ToLower(migBody[:8]) + migBody[8:], true},
		{"no prefix", gpuBody, false},
		{"lower-case prefix", "gpu-" + gpuBody, false},
		{"unknown prefix", "CPU-" + gpuBody, false},
		{"last group one digit short", gpu[:len(gpu)-1], false},
		{"last group one digit long", gpu + "0", false},
		{"non-hex digit", gpu[:len(gpu)-1] + "g", false},
		{"groups not dash-separated", "GPU-" + strings.ReplaceAll(gpuBody, "-", ""), false},
		{"leading space", " " + gpu, false},
		{"trailing text", gpu + " " + mig, false},
		{"empty", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := config.IsDeviceUUID(tc.in); got != tc.want {
				t.Fatalf("IsDeviceUUID(%q) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

// TestDeviceUUIDPattern_Unanchored: the exported pattern finds every UUID
// inside surrounding text, as a listing parser needs.
func TestDeviceUUIDPattern_Unanchored(t *testing.T) {
	gpu, mig := testkit.SupervisorFixtureGPUDevice, testkit.SupervisorFixtureMIGDevice
	text := "(UUID: " + gpu + ")\n  (UUID: " + mig + ")"
	got := regexp.MustCompile(config.DeviceUUIDPattern).FindAllString(text, -1)
	if len(got) != 2 || got[0] != gpu || got[1] != mig {
		t.Fatalf("DeviceUUIDPattern found %q in %q, want [%q %q]", got, text, gpu, mig)
	}
}

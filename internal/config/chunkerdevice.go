package config

// The chunker's device mode and the llama-server device flags
// chunker.args may carry (SR-3.5).
//
// # Modes
//
// chunker.device_mode says where the chunker (llama-server) runs:
//
//   - cpu (the default): on the CPU. Every CUDA device is hidden from it
//     (an empty CUDA_VISIBLE_DEVICES) and none of the model's layers is
//     offloaded.
//   - dedicated: on a GPU or MIG device of its own, never the embedder's
//     (chunker.device, or picked at each launch).
//   - shared: on the embedder's device, both resident at once.
//
// The supported chunker builds are llama.cpp's CPU build and a CUDA build.
// cpu mode hides CUDA devices only: a build on another GPU backend
// (Vulkan, SYCL) ignores CUDA_VISIBLE_DEVICES and is not supported.
//
// The supervisor applies the mode at each launch (internal/supervise,
// device.go): it owns the chunker's device flags and appends its own
// layer count after chunker.args.
//
// # Device flags in chunker.args
//
// llama-server's device-placement flags are -ngl/--gpu-layers/
// --n-gpu-layers, -dev/--device, -mg/--main-gpu, -ts/--tensor-split and
// -sm/--split-mode, each as "<flag> <value>" (two list items) or
// "<flag>=<value>" (one). Under dedicated and shared chunker.args may hold
// none of them. Under cpu it may hold only the two that keep the chunker
// on the CPU, so a config written before chunker.device_mode existed
// (which kept the chunker on the CPU with "--n-gpu-layers 0 --device
// none") still loads: -ngl/--gpu-layers/--n-gpu-layers 0 and -dev/--device
// none. Any other device flag or value, or a device flag with no value
// after it, is refused (SupervisorConfigChunkerArgsDeviceFlag). An item is
// read as a flag wherever it stands, so a device flag spelled as another
// flag's value is refused too.

import "strings"

// ChunkerDeviceMode is chunker.device_mode: where the chunker runs.
type ChunkerDeviceMode string

// The chunker device modes.
const (
	// ChunkerDeviceModeCPU runs the chunker on the CPU with every CUDA
	// device hidden. It is the default.
	ChunkerDeviceModeCPU ChunkerDeviceMode = "cpu"

	// ChunkerDeviceModeDedicated runs the chunker on a GPU or MIG device
	// the embedder does not use.
	ChunkerDeviceModeDedicated ChunkerDeviceMode = "dedicated"

	// ChunkerDeviceModeShared runs the chunker on the embedder's device.
	ChunkerDeviceModeShared ChunkerDeviceMode = "shared"
)

// ChunkerDeviceModes returns every chunker device mode, the default first.
func ChunkerDeviceModes() []ChunkerDeviceMode {
	return []ChunkerDeviceMode{ChunkerDeviceModeCPU, ChunkerDeviceModeDedicated, ChunkerDeviceModeShared}
}

// OnGPU reports whether m runs the chunker on a GPU (dedicated or shared).
// Every other value, the zero value included, is the CPU.
func (m ChunkerDeviceMode) OnGPU() bool {
	return m == ChunkerDeviceModeDedicated || m == ChunkerDeviceModeShared
}

// valid reports whether m is one of ChunkerDeviceModes.
func (m ChunkerDeviceMode) valid() bool {
	for _, v := range ChunkerDeviceModes() {
		if m == v {
			return true
		}
	}
	return false
}

// ChunkerGPULayersFlag is llama-server's flag for how many of the model's
// layers it offloads to its GPU. The supervisor passes it to the chunker
// after chunker.args.
const ChunkerGPULayersFlag = "--n-gpu-layers"

// chunkerDeviceFlags maps each llama-server device-placement flag to the
// one value that keeps the chunker on the CPU, or to "" when the flag has
// none.
var chunkerDeviceFlags = map[string]string{
	"-ngl":               "0",
	"--gpu-layers":       "0",
	ChunkerGPULayersFlag: "0",
	"-dev":               "none",
	"--device":           "none",
	"-mg":                "",
	"--main-gpu":         "",
	"-ts":                "",
	"--tensor-split":     "",
	"-sm":                "",
	"--split-mode":       "",
}

// chunkerArgsLeaveDevice reports whether args leave the chunker's device
// to mode (see the file comment's "Device flags in chunker.args"): under a
// GPU mode they hold no device flag; under any other mode only device
// flags whose value keeps the chunker on the CPU.
func chunkerArgsLeaveDevice(mode ChunkerDeviceMode, args []string) bool {
	for i := 0; i < len(args); i++ {
		flag, value, inline := strings.Cut(args[i], "=")
		cpuValue, isDeviceFlag := chunkerDeviceFlags[flag]
		if !isDeviceFlag {
			continue
		}
		if !inline {
			if i+1 == len(args) {
				return false
			}
			i++
			value = args[i]
		}
		if mode.OnGPU() || cpuValue == "" || value != cpuValue {
			return false
		}
	}
	return true
}

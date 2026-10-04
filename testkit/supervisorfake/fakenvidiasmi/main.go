// Command fakenvidiasmi is the supervisor tests' `nvidia-smi -L` stand-in
// (SR-16.3, SR-18.4). The testkit builds it once per test process beside
// the fake child and links its absolute path into the recall hook binary
// (supervise.NvidiaSMILinkSymbol), so a test-build supervisor runs it in
// place of nvidia-smi; in-process tests run it through
// supervise.NvidiaSMILister. It is never built into anything shipped.
//
// One run prints a constant listing chosen through the control directory
// in supervisorfake.NvidiaSMIDirEnvVar (protocol, listings and placeholder
// UUIDs: package supervisorfake, nvidiasmi.go) and exits with that
// listing's status, writing the listing's stdout and stderr text.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"time"

	"github.com/gabemahoney/recall/testkit/supervisorfake"
)

func main() {
	os.Exit(run())
}

func run() int {
	args := os.Args[1:]
	if len(args) != 1 || args[0] != supervisorfake.NvidiaSMIListFlag {
		fmt.Fprintf(os.Stderr, "fake nvidia-smi: unsupported argv %q (only %s)\n", args, supervisorfake.NvidiaSMIListFlag)
		return supervisorfake.ExitUsage
	}
	listing := supervisorfake.ListingDefault
	if dir := os.Getenv(supervisorfake.NvidiaSMIDirEnvVar); dir != "" {
		data, err := os.ReadFile(supervisorfake.NvidiaSMIListingPath(dir))
		switch {
		case err == nil:
			listing = supervisorfake.DeviceListing(strings.TrimSpace(string(data)))
		case !errors.Is(err, fs.ErrNotExist):
			fmt.Fprintf(os.Stderr, "fake nvidia-smi: %v\n", err)
			return supervisorfake.ExitSetup
		}
		if err := appendCall(dir, supervisorfake.NvidiaSMICall{PID: os.Getpid(), Args: args, Listing: listing}); err != nil {
			fmt.Fprintf(os.Stderr, "fake nvidia-smi: record run: %v\n", err)
			return supervisorfake.ExitSetup
		}
	}
	out, ok := supervisorfake.NvidiaSMIOutputOf(listing)
	if !ok {
		fmt.Fprintf(os.Stderr, "fake nvidia-smi: unknown listing %q\n", listing)
		return supervisorfake.ExitUsage
	}
	if out.Hang {
		time.Sleep(supervisorfake.HangFor)
	}
	if _, err := os.Stdout.WriteString(out.Stdout); err != nil {
		return supervisorfake.ExitSetup
	}
	if _, err := os.Stderr.WriteString(out.Stderr); err != nil {
		return supervisorfake.ExitSetup
	}
	return out.ExitCode
}

// appendCall appends one JSON line to the run log. Lines are short
// enough that each O_APPEND write lands whole.
func appendCall(dir string, call supervisorfake.NvidiaSMICall) error {
	line, err := json.Marshal(call)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(supervisorfake.NvidiaSMICallsPath(dir), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	_, werr := f.Write(append(line, '\n'))
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	return cerr
}

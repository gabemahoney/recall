package main

// Tests the runner's JSON-to-log boundary: quiet successes, failure diagnostics,
// subtest timings, interrupted tests, output failures and regular-file following.

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"

	_ "github.com/gabemahoney/recall/testkit/proctmp"
)

func TestRender(t *testing.T) {
	var input bytes.Buffer
	for _, e := range []event{
		{Action: "output", Package: "p", Test: "TestPass", Output: "=== RUN   TestPass\n"},
		{Action: "output", Package: "p", Test: "TestPass", Output: "    hidden log\n"},
		{Action: "pass", Package: "p", Test: "TestPass", Elapsed: 1.25},
		{Action: "output", Package: "p", Test: "TestParent/fail", Output: "    wanted diagnostic\n"},
		{Action: "output", Package: "p", Test: "TestParent/fail", Output: "--- FAIL: TestParent/fail (0.50s)\n"},
		{Action: "fail", Package: "p", Test: "TestParent/fail", Elapsed: .5},
		{Action: "skip", Package: "p", Test: "TestParent/skip"},
		{Action: "fail", Package: "p", Test: "TestParent", Elapsed: .75},
		{Action: "output", Package: "q", Output: "PASS\n"},
		{Action: "output", Package: "q", Output: "ok  q  0.1s\n"},
		{Action: "output", Package: "p", Test: "TestPanic", Output: "panic: interrupted test\n"},
		{Action: "output", Package: "p", Output: "FAIL  p  2.0s\n"},
		{Action: "fail", Package: "p"},
		{Action: "build-output", Output: "compiler diagnostic\n"},
	} {
		if err := json.NewEncoder(&input).Encode(e); err != nil {
			t.Fatal(err)
		}
	}
	// Build errors on go test's stderr are not JSON events.
	input.WriteString("build diagnostic\n")
	var output bytes.Buffer
	if err := render(&input, &output); err != nil {
		t.Fatal(err)
	}
	log, block, found := strings.Cut(output.String(), "RECALL-TEST-TIMINGS-BEGIN\n")
	if !found {
		t.Fatal("missing timing block")
	}
	if got, want := log, "RECALL-TIME\t1.250000\tpass\tp\tTestPass\nRECALL-TIME\t0.500000\tfail\tp\tTestParent/fail\n    wanted diagnostic\n--- FAIL: TestParent/fail (0.50s)\nRECALL-TIME\t0.000000\tskip\tp\tTestParent/skip\nRECALL-TIME\t0.750000\tfail\tp\tTestParent\nok  q  0.1s\nFAIL  p  2.0s\npanic: interrupted test\ncompiler diagnostic\nbuild diagnostic\n"; got != want {
		t.Errorf("log = %q, want %q", got, want)
	}
	if got, want := block, "seconds\tresult\tpackage\ttest\n1.250000\tpass\tp\tTestPass\n0.500000\tfail\tp\tTestParent/fail\n0.000000\tskip\tp\tTestParent/skip\n0.750000\tfail\tp\tTestParent\nRECALL-TEST-TIMINGS-END\n"; got != want {
		t.Errorf("timings = %q, want %q", got, want)
	}
}

type failedWriter struct{}

var errWrite = errors.New("write failed")

func (failedWriter) Write([]byte) (int, error) { return 0, errWrite }

func TestRenderWriteErrors(t *testing.T) {
	for _, tc := range []struct{ name, input string }{
		{"diagnostics", "build diagnostic\n"},
		{"timing block", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := render(strings.NewReader(tc.input), failedWriter{}); !errors.Is(err, errWrite) {
				t.Fatalf("error = %v, want write failure", err)
			}
		})
	}
}

func TestRenderInterruptedStream(t *testing.T) {
	var input bytes.Buffer
	for _, e := range []event{
		{Action: "run", Package: "q", Test: "TestFirst"},
		{Action: "output", Package: "q", Test: "TestFirst", Output: "first pending diagnostic\n"},
		{Action: "output", Package: "p", Test: "TestSecond", Output: "second pending diagnostic\n"},
	} {
		if err := json.NewEncoder(&input).Encode(e); err != nil {
			t.Fatal(err)
		}
	}
	readErr := errors.New("input interrupted")
	for _, tc := range []struct {
		name       string
		inputError error
		outputFail bool
		wantError  error
	}{
		{name: "EOF"},
		{name: "read error", inputError: readErr, wantError: readErr},
		{name: "flush write error", outputFail: true, wantError: errWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			var writer io.Writer = &output
			if tc.outputFail {
				writer = failedWriter{}
			}
			// Also exercise a complete final event without its trailing newline.
			var reader io.Reader = bytes.NewReader(bytes.TrimSuffix(input.Bytes(), []byte("\n")))
			if tc.inputError != nil {
				reader = io.MultiReader(reader, iotest.ErrReader(tc.inputError))
			}
			if err := render(reader, writer); !errors.Is(err, tc.wantError) {
				t.Fatalf("error = %v, want %v", err, tc.wantError)
			}
			if !tc.outputFail && output.String() != "first pending diagnostic\nsecond pending diagnostic\nRECALL-TEST-TIMINGS-BEGIN\nseconds\tresult\tpackage\ttest\nRECALL-TEST-TIMINGS-END\n" {
				t.Errorf("pending diagnostics = %q", &output)
			}
		})
	}
}

// A temporary EOF must not finish observation before the producer completes.
func TestFollowingReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		path, done := filepath.Join(dir, "events"), filepath.Join(dir, "done")
		if err := os.WriteFile(path, []byte("one"), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := f.Close(); err != nil {
				t.Error(err)
			}
		})
		r := &followingReader{file: f, done: done}
		buf := make([]byte, 3)
		if n, err := r.Read(buf); n != 3 || err != nil || string(buf) != "one" {
			t.Fatalf("initial read = %q, %d, %v", buf, n, err)
		}
		type result struct {
			text string
			err  error
		}
		read := make(chan result, 1)
		go func() {
			buf := make([]byte, 3)
			n, err := r.Read(buf)
			read <- result{string(buf[:n]), err}
		}()
		synctest.Wait()
		select {
		case got := <-read:
			t.Fatalf("read returned before producer completion: %+v", got)
		default:
		}
		writer, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := writer.WriteString("two")
		if err := errors.Join(writeErr, writer.Close()); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(done, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if got := <-read; got.text != "two" || got.err != nil {
			t.Fatalf("appended read = %+v", got)
		}
		if n, err := r.Read(buf); n != 0 || err != io.EOF {
			t.Fatalf("completed read = %d, %v", n, err)
		}
	})
}

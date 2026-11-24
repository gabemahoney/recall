// Command testoutput renders quiet live package output, completed-test timing
// checkpoints and a final table from go test -json. Failed tests keep their
// diagnostics; EOF/input errors flush unfinished tests' logs. It never decides
// the go test verdict.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

type event struct {
	Action, Package, Test, Output string
	Elapsed                       float64
}

func main() {
	var err error
	switch {
	case len(os.Args) == 1:
		err = render(os.Stdin, os.Stdout)
	case len(os.Args) == 4 && os.Args[1] == "--follow":
		err = follow(os.Args[2], os.Args[3])
	default:
		fmt.Fprintln(os.Stderr, "usage: testoutput [--follow JSON_FILE PRODUCER_DONE_FILE]")
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "testoutput:", err)
		os.Exit(1)
	}
}

// follow observes a regular file; exiting cannot close the producer's writer.
// The runner creates done only after waiting for the producer's exit.
func follow(path, done string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = render(&followingReader{file: f, done: done}, os.Stdout)
	return errors.Join(err, f.Close())
}

type followingReader struct {
	file *os.File
	done string
}

func (r *followingReader) Read(p []byte) (int, error) {
	for {
		n, err := r.file.Read(p)
		if n > 0 || err != io.EOF {
			return n, err
		}
		if _, err := os.Stat(r.done); err == nil {
			// Re-read after the completion signal: the producer may have
			// appended its final bytes between the first read and Stat.
			return r.file.Read(p)
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func render(input io.Reader, output io.Writer) error {
	var timings strings.Builder
	timings.WriteString("RECALL-TEST-TIMINGS-BEGIN\nseconds\tresult\tpackage\ttest\n")
	// Keep only running tests' logs. Successful tests' verbose output is
	// discarded; failures and stream interruption flush pending diagnostics.
	type testKey struct{ pkg, test string }
	pending := make(map[testKey]*strings.Builder)
	var order []testKey
	write := func(s string) error {
		_, err := io.WriteString(output, s)
		return err
	}
	flushPending := func(pkg string) error {
		for _, key := range order {
			if b := pending[key]; (pkg == "" || key.pkg == pkg) && b != nil {
				if err := write(b.String()); err != nil {
					return err
				}
				delete(pending, key)
			}
		}
		return nil
	}
	reader := bufio.NewReader(input)
	for {
		line, readErr := reader.ReadString('\n')
		if len(line) > 0 {
			var e event
			if err := json.Unmarshal([]byte(line), &e); err != nil || e.Action == "" {
				// The go command writes build diagnostics directly to stderr.
				if err := write(line); err != nil {
					return err
				}
			} else if e.Test == "" {
				if e.Action == "fail" {
					if err := flushPending(e.Package); err != nil {
						return err
					}
				}
				if (e.Action == "output" || e.Action == "build-output") && e.Output != "PASS\n" {
					if err := write(e.Output); err != nil {
						return err
					}
				}
			} else {
				key := testKey{e.Package, e.Test}
				switch e.Action {
				case "output":
					if !strings.HasPrefix(e.Output, "=== ") {
						if pending[key] == nil {
							pending[key] = &strings.Builder{}
							order = append(order, key)
						}
						pending[key].WriteString(e.Output)
					}
				case "pass", "fail", "skip":
					// strings.Builder writes always succeed.
					fmt.Fprintf(&timings, "%.6f\t%s\t%s\t%s\n", e.Elapsed, e.Action, e.Package, e.Test)
					if err := write(fmt.Sprintf("RECALL-TIME\t%.6f\t%s\t%s\t%s\n", e.Elapsed, e.Action, e.Package, e.Test)); err != nil {
						return err
					}
					if b := pending[key]; e.Action == "fail" && b != nil {
						if err := write(b.String()); err != nil {
							return err
						}
					}
					delete(pending, key)
				}
			}
		}
		if readErr != nil {
			if err := flushPending(""); err != nil {
				return err
			}
			timings.WriteString("RECALL-TEST-TIMINGS-END\n")
			if err := write(timings.String()); err != nil {
				return err
			}
			if readErr == io.EOF {
				return nil
			}
			return readErr
		}
	}
}

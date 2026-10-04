package drainrun

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// sandboxDirName is the directory inside the test state directory that
// holds the test serve's home, XDG directories, temp directory and log.
// It goes away with the state directory at teardown.
const sandboxDirName = ".drainrun"

// serveLogName is the test serve's combined stdout and stderr.
const serveLogName = "serve.log"

// testServe is the test `recall serve`, a child of this process. It is
// the only process the driver ever signals, and only by the PID it
// started.
type testServe struct {
	cmd     *exec.Cmd
	logPath string
	logFile *os.File
	exited  chan struct{}
	waitErr error
}

// serveEnv is the test serve's whole environment, built from scratch:
// nothing is inherited from the driver's environment. The home and XDG
// directories point inside the test state directory, so the test serve
// can never read the operator's supervisor config or write below a
// production directory; the embedder tier and both sidecar endpoints
// are the ones the run was given.
func serveEnv(sandbox, teiEndpoint, llmEndpoint string) []string {
	return []string{
		"HOME=" + filepath.Join(sandbox, "home"),
		config.ConfigHomeEnvVar + "=" + filepath.Join(sandbox, "config"),
		"XDG_DATA_HOME=" + filepath.Join(sandbox, "data"),
		config.StateHomeEnvVar + "=" + filepath.Join(sandbox, "state"),
		"XDG_CACHE_HOME=" + filepath.Join(sandbox, "cache"),
		"TMPDIR=" + filepath.Join(sandbox, "tmp"),
		config.EmbedderEnvVar + "=" + config.EmbedderTierTEI,
		config.TEIEndpointEnvVar + "=" + teiEndpoint,
		config.LLMEndpointEnvVar + "=" + llmEndpoint,
	}
}

// startServe creates the sandbox inside stateDir and starts
// `recall --state-dir <stateDir> serve --mcp-port <port>`.
func startServe(recallBin, stateDir string, port int, teiEndpoint, llmEndpoint string) (*testServe, error) {
	sandbox := filepath.Join(stateDir, sandboxDirName)
	for _, sub := range []string{"home", "config", "data", "state", "cache", "tmp"} {
		if err := os.MkdirAll(filepath.Join(sandbox, sub), 0o700); err != nil {
			return nil, fmt.Errorf("create the test serve's sandbox: %w", err)
		}
	}
	logPath := filepath.Join(sandbox, serveLogName)
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create the test serve's log: %w", err)
	}
	cmd := exec.Command(recallBin,
		"--state-dir", stateDir,
		"serve",
		"--mcp-port", strconv.Itoa(port),
	)
	cmd.Env = serveEnv(sandbox, teiEndpoint, llmEndpoint)
	cmd.Dir = sandbox
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start the test serve: %w", err)
	}
	s := &testServe{cmd: cmd, logPath: logPath, logFile: logFile, exited: make(chan struct{})}
	go func() {
		s.waitErr = cmd.Wait()
		close(s.exited)
	}()
	return s, nil
}

// pid is the test serve's process ID.
func (s *testServe) pid() int { return s.cmd.Process.Pid }

// hasExited reports whether the test serve has exited.
func (s *testServe) hasExited() bool {
	select {
	case <-s.exited:
		return true
	default:
		return false
	}
}

// exitDescription describes how the test serve exited.
func (s *testServe) exitDescription() string {
	if s.waitErr == nil {
		return "exited with status 0"
	}
	return s.waitErr.Error()
}

// stop ends the test serve: SIGTERM, then SIGKILL if it has not exited
// within grace. Both go to the PID this driver started, never to a
// process group or a name. Idempotent.
func (s *testServe) stop(grace time.Duration) error {
	defer func() { _ = s.logFile.Close() }()
	if s.hasExited() {
		return nil
	}
	if err := s.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("signal the test serve (pid %d): %w", s.pid(), err)
	}
	select {
	case <-s.exited:
		return nil
	case <-time.After(grace):
	}
	if err := s.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("kill the test serve (pid %d): %w", s.pid(), err)
	}
	<-s.exited
	return fmt.Errorf("the test serve (pid %d) did not exit within %s of SIGTERM and was killed", s.pid(), grace)
}

// logTail returns up to n trailing lines of the test serve's log.
func (s *testServe) logTail(n int) string {
	f, err := os.Open(s.logPath)
	if err != nil {
		return ""
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		lines = append(lines, sc.Text())
		if len(lines) > n {
			lines = lines[1:]
		}
	}
	return strings.Join(lines, "\n")
}

// waitReady waits until the test serve's MCP surface answers an HTTP
// request, the test serve exits, ctx ends, or timeout elapses.
func (s *testServe) waitReady(ctx context.Context, port int, timeout time.Duration) error {
	url := fmt.Sprintf("http://127.0.0.1:%d", port)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(timeout)
	for {
		if s.hasExited() {
			return fmt.Errorf("the test serve %s before its MCP surface came up", s.exitDescription())
		}
		if mcpAnswers(ctx, client, url) {
			if s.hasExited() {
				return fmt.Errorf("the test serve %s; port %d is answered by another process", s.exitDescription(), port)
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the test serve's MCP surface on port %d did not come up within %s", port, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.exited:
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// mcpAnswers posts one MCP initialize request and reports whether any
// HTTP response came back: the handler answering at all means the
// surface is up.
func mcpAnswers(ctx context.Context, client *http.Client, url string) bool {
	body := strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, body)
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return true
}

// portFree reports whether nothing listens on 127.0.0.1:port, by
// binding it briefly.
func portFree(port int) bool {
	l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return false
	}
	_ = l.Close()
	return true
}

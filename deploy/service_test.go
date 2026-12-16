package deploy_test

// Tests the service asset and the start command's foreground dispatch with
// test-owned scripts and manager clients. No real manager, supervisor or
// serve is started. Real cgroup membership and boot startup need a host check.

import (
	"bufio"
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/testkit"
)

func TestServiceUnit(t *testing.T) {
	unit := string(deploy.ServiceUnitTemplate())
	for _, line := range []string{
		"Type=simple", "ExecStart=\"" + deploy.AutostartBinDirPlaceholder + "/" + deploy.StartCommandFile + "\" --service",
		`ExecStop=/bin/sh -c 'if [ -n "$$1" ]; then shift; exec "$$@"; fi' sh "${MAINPID}" "` + deploy.AutostartBinDirPlaceholder + `/recall" supervise stop`,
		"TimeoutStopSec=240s", "Slice=background.slice", "KillMode=process", "Restart=on-failure", "RestartSec=30s",
		"ManagedOOMPreference=avoid", "WantedBy=default.target",
	} {
		if !strings.Contains("\n"+unit, "\n"+line+"\n") {
			t.Errorf("unit missing %q", line)
		}
	}
}

func TestServiceStartKeepsForegroundAndLoginIsIdempotent(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	bin := filepath.Join(root, "bin with spaces")
	state := filepath.Join(root, "state")
	control := filepath.Join(state, "recall", "supervisor")
	for _, dir := range []string{bin, control} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(name string, data []byte) {
		t.Helper()
		if err := testkit.WriteExecutable(filepath.Join(bin, name), data, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write(deploy.StartCommandFile, deploy.StartCommandScript())
	write("recall", []byte("#!/bin/sh\nexit 99\n"))
	// A blocking builtin keeps the stub and its lock alive without a child.
	write(deploy.RespawnLoopFile, []byte(`#!/usr/bin/env bash
control=$XDG_STATE_HOME/recall/supervisor
exec 9>> "$control/loop.lock"
flock -n 9 || exit 73
printf '%s\n' "$$" "$1" "$PATH" "$LANG" "${XDG_RUNTIME_DIR-unset}" "${DBUS_SESSION_BUS_ADDRESS-unset}" "${INVOCATION_ID-unset}" "${START_SENTINEL-unset}"
read -r line < "$control/hold"
`))
	for _, client := range []string{"systemctl", "systemd-run", "setsid"} {
		write(client, []byte("#!/bin/sh\nprintf called > \"$HOME/client-called\"\nexit 91\n"))
	}
	if err := syscall.Mkfifo(filepath.Join(control, "hold"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(control, "stop"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := filepath.Join(bin, deploy.StartCommandFile)
	cmd := exec.CommandContext(ctx, start, "--service")
	cmd.Env = []string{"HOME=" + root, "PATH=" + bin + ":/usr/bin:/bin", "XDG_STATE_HOME=" + state,
		"XDG_RUNTIME_DIR=" + root, "DBUS_SESSION_BUS_ADDRESS=test-only", "INVOCATION_ID=test-only", "START_SENTINEL=test-only"}
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// The stub intentionally blocks. Kill and reap the test-owned process.
		if err := cmd.Process.Kill(); err != nil && err != os.ErrProcessDone {
			t.Errorf("kill service stub: %v", err)
		}
		if err := cmd.Wait(); err == nil {
			t.Error("service stub exited before cleanup")
		}
	})
	scanner := bufio.NewScanner(stdout)
	want := []string{strconv.Itoa(cmd.Process.Pid), filepath.Join(bin, "recall"), "/usr/local/bin:/usr/bin:/bin", "C.UTF-8", "unset", "unset", "unset", "unset"}
	for _, value := range want {
		if !scanner.Scan() {
			t.Fatalf("service loop did not report startup: %v", scanner.Err())
		}
		if got := scanner.Text(); got != value {
			t.Fatalf("service loop output %q, want %q", got, value)
		}
	}
	if _, err := os.Stat(filepath.Join(control, "stop")); !os.IsNotExist(err) {
		t.Fatalf("service start did not clear stop marker: %v", err)
	}
	// The desktop entry still uses the default mode. Its start must observe
	// the service's lock and return before any client or detached launch.
	if !bytes.Contains(deploy.AutostartEntryTemplate(), []byte("/recall-supervise-start\"\n")) {
		t.Fatal("desktop entry no longer runs the default start command")
	}
	for _, args := range [][]string{nil, {"--service"}} {
		again := exec.CommandContext(ctx, start, args...)
		again.Env = cmd.Env
		out, err := again.CombinedOutput()
		if err != nil || !bytes.Contains(out, []byte("nothing new was started")) {
			t.Fatalf("second start %v: %v: %s", args, err, out)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "client-called")); !os.IsNotExist(err) {
		t.Fatalf("service or duplicate login start called a manager client or setsid: %v", err)
	}
}

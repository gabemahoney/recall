package supervise

// The explicit-stop exception to supervisor isolation: cancel recovery of
// recall's one installed user unit. This never imports manager environment
// or changes any other unit. Manual/non-systemd starts need no manager.

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

const (
	serviceUnitName        = "recall-supervise.service"
	serviceClientTimeout   = 5 * time.Second
	serviceClientWaitDelay = time.Second
)

func stopInstalledService(ctx context.Context) error {
	program, err := exec.LookPath("systemctl")
	if err != nil {
		return nil // systemd is optional
	}
	// Carry only the existing user-manager connection variables, never
	// secrets or the caller's other session environment, into the client.
	env := []string{"HOME=" + os.Getenv("HOME"), "PATH=/usr/local/bin:/usr/bin:/bin", "LANG=C.UTF-8"}
	for _, name := range []string{"XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"} {
		if value := os.Getenv(name); value != "" {
			env = append(env, name+"="+value)
		}
	}
	call := func(args ...string) ([]byte, error) {
		callCtx, cancel := context.WithTimeout(ctx, serviceClientTimeout)
		defer cancel()
		cmd := exec.CommandContext(callCtx, program, args...)
		cmd.Env = env
		cmd.WaitDelay = serviceClientWaitDelay
		return cmd.Output()
	}
	// list-units reports only units already in memory, including inactive
	// ones with --all. Do not load an otherwise unloaded installed unit.
	loaded, err := call("--user", "list-units", "--all", "--plain", "--no-legend", serviceUnitName)
	fields := strings.Fields(string(loaded))
	if err != nil || len(fields) < 2 || fields[0] != serviceUnitName || fields[1] != "loaded" {
		return nil // no reachable manager or no loaded installed unit
	}
	// Stop attempts the verified supervisor signal first. ExecStop itself
	// runs Stop: never wait on that job, or on another Stop waiting for our
	// supervisor.lock.
	if _, err := call("--user", "--no-block", "stop", serviceUnitName); err != nil {
		return fmt.Errorf("cannot cancel recovery of %s; check the user manager and stop that unit: %w", serviceUnitName, err)
	}
	return nil
}

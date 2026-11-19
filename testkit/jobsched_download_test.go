package testkit

// Tests the job images' shared module-download retry boundary and wiring.
// Stand-in commands inject download failures and record waits without networking or sleeping.

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestJobschedModuleDownload(t *testing.T) {
	root := moduleRoot(t)
	for _, image := range []string{"untagged", "integration"} {
		t.Run(image, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(root, "deploy/jobsched", image, "Dockerfile"))
			if err != nil {
				t.Fatal(err)
			}
			text := string(data)
			if !strings.Contains(text, "COPY deploy/jobsched/go-mod-download.sh /usr/local/bin/go-mod-download.sh\nRUN sh /usr/local/bin/go-mod-download.sh\n") || strings.Contains(text, "RUN go mod download") {
				t.Fatal("image must copy and run the shared downloader in its module-cache layer")
			}
		})
	}

	for _, tc := range []struct {
		name, attempts, backoff, failUntil, calls, waits string
		status                                           int
	}{
		{name: "immediate success", calls: "mod download\n", failUntil: "0"},
		{name: "transient failure", backoff: "0", failUntil: "1", calls: strings.Repeat("mod download\n", 2), waits: "0\n"},
		{name: "default exhaustion", failUntil: "99", calls: strings.Repeat("mod download\n", 5), waits: "2\n4\n8\n16\n", status: 23},
		{name: "overridden exhaustion", attempts: "3", backoff: "7", failUntil: "99", calls: strings.Repeat("mod download\n", 3), waits: "7\n14\n", status: 23},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, body := range map[string]string{
				"go": `#!/bin/sh
printf '%s\n' "$*" >> "$CALLS"
n=0
if [ -f "$COUNT" ]; then read -r n < "$COUNT"; fi
n=$((n + 1))
printf '%s\n' "$n" > "$COUNT"
if [ "$n" -le "$FAIL_UNTIL" ]; then exit 23; fi
`,
				"sleep": "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$WAITS\"\n",
			} {
				if err := WriteExecutable(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.CommandContext(t.Context(), "sh", filepath.Join(root, "deploy/jobsched/go-mod-download.sh"))
			cmd.Dir = dir
			cmd.Env = append(os.Environ(), "PATH="+dir, "CALLS="+filepath.Join(dir, "calls"), "COUNT="+filepath.Join(dir, "count"), "WAITS="+filepath.Join(dir, "waits"), "FAIL_UNTIL="+tc.failUntil,
				"GO_MOD_DOWNLOAD_ATTEMPTS="+tc.attempts, "GO_MOD_DOWNLOAD_BACKOFF_SECONDS="+tc.backoff)
			out, err := cmd.CombinedOutput()
			status := 0
			if err != nil {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatal(err)
				}
				status = exitErr.ExitCode()
			}
			if status != tc.status {
				t.Fatalf("exit = %d, want %d; output:\n%s", status, tc.status, out)
			}
			for name, want := range map[string]string{"calls": tc.calls, "waits": tc.waits} {
				got, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil && !(want == "" && errors.Is(err, os.ErrNotExist)) {
					t.Fatal(err)
				}
				if string(got) != want {
					t.Errorf("%s = %q, want %q; output:\n%s", name, got, want, out)
				}
			}
		})
	}
}

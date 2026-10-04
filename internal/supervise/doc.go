// Package supervise is recall's supervisor: `recall supervise run | stop |
// restart <child>` keeps `recall serve` running (SR-16.2, SR-16.4, SR-15.3,
// SR-18.4). cmd/recall binds the CLI; everything else lives here.
//
// Files:
//
//   - supervisor.go: Run, the supervision loop (adoption, relaunch,
//     restart requests, shutdown).
//   - child.go: launching, readiness, stopping one child.
//   - backoff.go: the restart policy and restart accounting.
//   - state.go: the durable heartbeat and per-child state, its one writer
//     (WriteState) and one reader (ReadState).
//   - heartbeat.go: the heartbeat cadence (RunHeartbeat).
//   - control.go: the control directory (lock, control record, stop
//     marker, restart requests) and its protocol.
//   - stop.go: the operator side of stop and restart.
//   - env.go: serve's environment allowlist.
//   - logs.go: rotated, size-capped logs and the 100 MB budget.
//   - procident.go: the start identity guarding against PID reuse.
//   - hook.go: the link-time test-build hook.
//   - clock.go, fakeclock.go: the injectable clock and its fake.
//
// The package imports only internal/config and the standard library, so
// status readers (internal/availability) can import it without a cycle.
package supervise

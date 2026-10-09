// Package supervise is recall's supervisor: `recall supervise run | stop |
// restart <child>` keeps `recall serve` and its two sidecars (the embedder
// and the chunker) running (SR-16.2, SR-16.3, SR-16.4, SR-15.3, SR-16.5,
// SR-18.4). cmd/recall binds the CLI; everything else lives here.
//
// Files:
//
//   - supervisor.go: Run, the supervision loop (start order and the
//     readiness bound, adoption, port conflicts, relaunch, restart
//     requests, shutdown).
//   - child.go: each child's argv and launch spec; launching, readiness,
//     stopping one child.
//   - device.go: the embedder's device rule and the chunker's
//     (chunker.device_mode: cpu, dedicated or shared): the `nvidia-smi -L`
//     parser, the selection rules and the DeviceResolver and
//     ChunkerDeviceResolver seams.
//   - backoff.go: the restart policy and restart accounting.
//   - state.go: the durable heartbeat and per-child state, its one writer
//     (WriteState) and one reader (ReadState).
//   - heartbeat.go: the heartbeat cadence (RunHeartbeat).
//   - control.go: the control directory (lock, control record, stop
//     marker, restart requests) and its protocol.
//   - stop.go: the operator side of stop and restart.
//   - env.go: the children's environment allowlists.
//   - logs.go: rotated, size-capped logs and the 100 MB budget.
//   - procident.go: the start identity guarding against PID reuse.
//   - procread.go: identity-checked reads of recall's own processes'
//     arguments and environment, and finding the respawn loop through
//     its lock, for the secrets-exposure check.
//   - portowner.go: which process holds a port's listening socket.
//   - hook.go: the link-time test-build hook.
//   - clock.go, fakeclock.go: the injectable clock and its fake.
//
// The package imports only internal/config and the standard library, so
// status readers (internal/availability) can import it without a cycle.
package supervise

# Status goldens from 237ea59

These files are the exact bytes that `recall status` printed at commit
237ea59, before status had a supervisor block, with the deliberate
baseline moves listed under "Baseline changes since 237ea59". With no
supervisor state, current output must match them byte for byte
(SR-14.1, SR-17).
`test/acceptance/cross_surface_status_test.go` checks this through
`testkit.StatusGolden`.

| File | Surface |
| --- | --- |
| `<scenario>_cli_json.golden` | stdout of `recall status --json` |
| `<scenario>_cli_table.golden` | stdout of `recall status` |
| `<scenario>_mcp_text.golden` | TextContent of the `recall_status` MCP tool |

There are two scenarios, which match the two in
`cross_surface_status_test.go`:

- `healthy`: fake embedder tier and a reachable fake llama-server, in
  open mode (no connector instance configured).
- `embedder_down`: TEI tier pointed at a closed loopback port, with a
  reachable fake llama-server.

## Baseline changes since 237ea59

The files are the 237ea59 bytes except where a later bee moved the
baseline on purpose. Each move is listed here, and each changes only
the lines named.

- **b.u26 (decision C, SR-14.1/SR-17 baseline moves).** The legacy
  Slack Socket Mode tail was removed, and with it the tail probe. In
  open mode the ingest path now reports `not_operational` with the
  reason `no ingest source configured` (`availability.ReasonNoIngestSource`),
  in the precedence slot the tail's `ingest tail unavailable` held. The
  `healthy` scenario's ingest reason changed accordingly: line 7 of
  `healthy_cli_json.golden` and `healthy_mcp_text.golden`, and the
  reason column of line 3 of `healthy_cli_table.golden`. The ingest
  state and every other byte are unchanged. The `embedder_down` files
  are unchanged: the embedder reason outranks the ingest source.

## How they were captured

They were captured once from a 237ea59 checkout in a throwaway scratch
directory, which was then removed. A throwaway test in that checkout's
`testkit` package ran the two scenarios through that checkout's own
`testkit.Load` and `testkit.StartServe`, against the `recall` binary
built from 237ea59. It wrote each surface's stdout or TextContent
unmodified. `XDG_CACHE_HOME` pointed at the scratch directory, so the
237ea59 binary never replaced the shared testkit build.

The files contain only state names and reason strings. They hold no
paths, ports, PIDs or times, so they are the same on every machine.
Do not regenerate them from a later commit. If you do, they stop being
a fixed baseline. A deliberate baseline move edits only the bytes it
changes, by hand, and is recorded under "Baseline changes since
237ea59" above.

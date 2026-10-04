# Status goldens from 237ea59

These files are the exact bytes that `recall status` printed at commit
237ea59, before status had a supervisor block. With no supervisor state,
current output must match them byte for byte (SR-14.1, SR-17).
`test/acceptance/cross_surface_status_test.go` checks this through
`testkit.StatusGolden`.

| File | Surface |
| --- | --- |
| `<scenario>_cli_json.golden` | stdout of `recall status --json` |
| `<scenario>_cli_table.golden` | stdout of `recall status` |
| `<scenario>_mcp_text.golden` | TextContent of the `recall_status` MCP tool |

There are two scenarios, which match the two in
`cross_surface_status_test.go`:

- `healthy`: fake embedder tier and a reachable fake llama-server. The
  harness serve has no Slack tail.
- `embedder_down`: TEI tier pointed at a closed loopback port, with a
  reachable fake llama-server.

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
a fixed baseline.

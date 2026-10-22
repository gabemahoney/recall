# Bug writing guide

What a recall bug report needs beyond the usual description, steps,
expected and actual results, and logs. One bug per report.

- **Environment:** the recall version or commit; the surface (CLI or MCP,
  and for MCP the transport, stdio bridge or HTTP); the TEI and
  llama-server endpoints, whether they are reachable and on GPU or CPU; and
  the relevant state (state directory, `model_config.yaml`, ingest or
  upgrade in flight).
- **Steps:** exact, copy-pasteable commands with every flag. For a test
  failure, give the `go test` or `make release-validate` command, the
  failing test's name, and whether the untagged suite also fails.
- **Expected result:** cite the contract when there is one
  (docs/reference/surfaces.md, another public contract or an architecture
  doc). A difference between surfaces is a bug unless
  docs/reference/surfaces.md lists it as deliberate.

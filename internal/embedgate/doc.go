// Package embedgate coordinates recall serve background embedding (SR-10.5).
// Message producers and the Topic embed worker share one optional gate; query
// embeds and availability probes remain ungated. The design, stretches, turns
// and admission rules are in docs/architecture/topics.md, "The embedder gate".
// The Topic embed worker produces both Topic work and Topic re-embed backlog
// batches. Backlog and its split retries use rule 5; waiting backlog is
// withdrawn when higher-priority Topic work becomes ready.
//
// # The RECALL_EMBED_GATE_LOG seam
//
// EnvLog names the test seam. When RECALL_EMBED_GATE_LOG names a file,
// serve's gate appends one JSON line to it per completed batch, written
// at its completion, and one per stretch start or end, written as it
// happens. Unset or empty, the production default, is off and no file
// is created or touched.
//
// Each line (Line) is a JSON object holding exactly one key: "batch",
// with the BatchRecord fields seq, side, kind, inputs, reached, admitted
// and completed, or "stretch", with the StretchEvent fields producer,
// id, edge ("start" or "end") and time. Times are RFC 3339 in UTC.
// Lines carry counts, labels, sequence numbers and times only, never
// input text. Lines of concurrent batches may appear out of sequence
// order; seq gives the admission order. DecodeLine and DecodeLines read
// the format strictly.
//
// The file is opened for append, created owner-only if missing. Open
// and write failures, an unopenable path included, are silent: the seam
// never blocks, slows or fails an admission or an embed call, and a
// failed open is retried on the next line. Serve closes the sink after
// every worker has stopped.
package embedgate

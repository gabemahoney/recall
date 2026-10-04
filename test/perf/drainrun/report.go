package drainrun

import (
	"fmt"
	"strings"
	"time"
)

// FormatSummary renders a run's record as "key: value" lines for
// pasting into a ticket. A pending-disk run renders its fixed verdict
// line; a run refused before the pre-flight renders only the verdict.
func FormatSummary(res Result) string {
	var b strings.Builder
	line := func(key, format string, args ...any) {
		fmt.Fprintf(&b, "%s: %s\n", key, fmt.Sprintf(format, args...))
	}
	line("verdict", "%s", res.Verdict)
	if res.Verdict == VerdictPendingDisk {
		b.WriteString(res.PreFlight.PendingLine() + "\n")
		return b.String()
	}
	if res.PreFlight.Required == 0 {
		return b.String()
	}
	line("pre-flight", "%s", strings.TrimPrefix(res.PreFlight.Line(), "pre-flight: "))
	if w := res.PreFlight.watchdogStatus(); w != "" {
		line("watchdog", "%s", w)
	}
	line("state_dir", "%s", res.StateDir)
	line("mcp_port", "%d", res.MCPPort)
	if res.Generated.Digest != "" {
		line("seed", "%d", res.Generated.Seed)
		line("messages", "%d", res.Generated.Messages)
		line("conversations", "%d", res.Generated.Conversations)
		line("digest", "%s", res.Generated.Digest)
		line("pending_at_start", "embed %d, chunk %d", res.Generated.PendingEmbed, res.Generated.PendingChunk)
		line("generation_time", "%s", res.GenerationTime.Round(time.Millisecond))
	}
	if !res.RunStart.IsZero() {
		line("serve_pid", "%d", res.ServePID)
		line("run_start", "%s", res.RunStart.UTC().Format(time.RFC3339))
		line("embed_drain", "%s; embed rows done %d, failed %d, remaining %d",
			elapsed(res.EmbedComplete, res.EmbedElapsed), res.Embed.Done, res.Embed.Failed, res.Embed.Remaining())
		line("chunk_drain", "%s; chunk rows done %d, failed %d, remaining %d; summary rows done %d, failed %d, remaining %d",
			elapsed(res.ChunkComplete, res.ChunkElapsed),
			res.Chunk.Done, res.Chunk.Failed, res.Chunk.Remaining(),
			res.Summary.Done, res.Summary.Failed, res.Summary.Remaining())
		line("items", "%d (item embeddings %d)", res.Counts.Items, res.Counts.ItemEmbeddings)
		line("chunks", "%d (with summary %d, chunk embeddings %d)",
			res.Counts.Chunks, res.Counts.ChunksWithSummary, res.Counts.ChunkEmbeddings)
		line("test_db_bytes_at_end", "%d (%s)", res.TestDBBytes, gb(uint64(max(res.TestDBBytes, 0))))
	}
	line("free_before", "%d bytes (%s)", res.PreFlight.Free, gb(res.PreFlight.Free))
	if res.FreeAtEnd > 0 {
		line("free_at_end", "%d bytes (%s)", res.FreeAtEnd, gb(res.FreeAtEnd))
	}
	if res.FreeAfter > 0 {
		line("free_after", "%d bytes (%s)", res.FreeAfter, gb(res.FreeAfter))
	}
	line("state_dir_removed", "%t", res.StateDirRemoved)
	return b.String()
}

// elapsed renders a drain's duration, or "incomplete".
func elapsed(complete bool, d time.Duration) string {
	if !complete {
		return "incomplete"
	}
	return fmt.Sprintf("complete after %s", d.Round(time.Millisecond))
}

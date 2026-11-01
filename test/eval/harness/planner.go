package harness

// Plan is the capture target: a structured projection of the recall
// query CLI flag surface. The batch seam captures a Plan from each
// planned `recall query` invocation and the executor replays it.
// Channel and Author may hold either roster IDs (passed through
// verbatim by the executor) or workspace names/keys (resolved to IDs
// via the manifest by the executor seam).
// Poster IDs and names are replayed verbatim without manifest resolution.
type Plan struct {
	Mode    string `json:"mode"`
	Text    string `json:"text"`
	Channel string `json:"channel,omitempty"`
	Author  string `json:"author,omitempty"`
	After   string `json:"after,omitempty"`
	Before  string `json:"before,omitempty"`
	K       int    `json:"k,omitempty"`
	// Poster holds the --poster value verbatim; nil means absent.
	// An explicit empty value is retained so the CLI validates it.
	Poster *string `json:"poster,omitempty"`
	// HalfLifeDays holds the --half-life-days value verbatim (a float
	// as authored); empty means the flag was absent.
	HalfLifeDays string `json:"half_life_days,omitempty"`
	// Intent holds the --intent value verbatim (a free-form string, the
	// question text as authored); empty means the flag was absent.
	Intent string `json:"intent,omitempty"`
	// Filter holds the --filter values verbatim, one element per
	// occurrence (--filter is StringArrayVar on the CLI, repeatable);
	// an empty slice means the flag was absent.
	Filter []string `json:"filter,omitempty"`
	// Source holds the --source value verbatim; empty means the flag
	// was absent.
	Source string `json:"source,omitempty"`
	// MaxTotal holds the --max-total value (an integer, mirroring K); 0
	// means the flag was absent. Because 0 is the absent sentinel, an
	// explicit --max-total 0 is unrepresentable; non-zero values (including
	// authored negatives) are emitted so the CLI rejects them itself.
	MaxTotal int `json:"max_total,omitempty"`
	// Cursor holds the --cursor value verbatim; empty means the flag
	// was absent.
	Cursor    string `json:"cursor,omitempty"`
	Rationale string `json:"rationale,omitempty"`
}

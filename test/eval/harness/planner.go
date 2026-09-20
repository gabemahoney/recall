package harness

// Plan is the capture target: a structured projection of the recall
// query CLI flag surface. The batch seam captures a Plan from each
// planned `recall query` invocation and the executor replays it.
// Channel and Author may hold either roster IDs (passed through
// verbatim by the executor) or workspace names/keys (resolved to IDs
// via the manifest by the executor seam).
type Plan struct {
	Mode    string `json:"mode"`
	Text    string `json:"text"`
	Channel string `json:"channel,omitempty"`
	Author  string `json:"author,omitempty"`
	After   string `json:"after,omitempty"`
	Before  string `json:"before,omitempty"`
	K       int    `json:"k,omitempty"`
	// HalfLifeDays holds the --half-life-days value verbatim (a float
	// as authored); empty means the flag was absent.
	HalfLifeDays string `json:"half_life_days,omitempty"`
	// Intent holds the --intent value verbatim (a free-form string, the
	// question text as authored); empty means the flag was absent.
	Intent    string `json:"intent,omitempty"`
	Rationale string `json:"rationale,omitempty"`
}

package core

// Surface attribution seam (SR-3.1, SR-6).
//
// The surface label names WHICH logical binding a query arrived through —
// cli or mcp (plus the retained historical rest value) — so the
// query-log capture stage (SR-3, Task 2) can
// record it alongside the request id. It is a core LOGGING concern: it
// travels INTO core.QueryPage as a QueryOption and is read only by the
// capture write. It is never serialized on the wire, never part of a
// response, cursor, or error — which is precisely why it lives here in
// internal/core rather than in coretype (coretype types cross the wire;
// this one does not). coretype.RetrievalMode is the enumerated-string
// precedent this type follows in SHAPE only, not in location.

// Surface is the enumerated string naming the logical binding a query
// entered through. The value set is closed: the live cli and mcp
// surfaces, the retained historical rest value (see SurfaceREST), plus
// the reserved SurfaceDirect default applied when a caller omits
// WithSurface (unit tests, in-process entry points).
type Surface string

const (
	// SurfaceDirect is the reserved default surface stamped when a caller
	// does not pass WithSurface — an in-process or test entry point that
	// dials QueryPage directly rather than through a cmd/recall binding.
	SurfaceDirect Surface = "direct"
	// SurfaceCLI labels queries entering through the `recall` CLI one-shot
	// path (cmd/recall/query.go → QueryPageStateDir).
	SurfaceCLI Surface = "cli"
	// SurfaceREST labels queries that entered through the REST surface, which
	// has since been removed (idea b.256). The constant is retained
	// deliberately for compatibility with historical query_log rows recorded
	// while REST existed (retention decided by epic t1.kjb.96's sweep, SR-8);
	// no live binding stamps it.
	SurfaceREST Surface = "rest"
	// SurfaceMCP labels queries entering through the MCP surface over
	// either transport — the resident Streamable HTTP endpoint and the
	// mcp-stdio bridge that forwards to it (wired in buildMCPDeps).
	SurfaceMCP Surface = "mcp"
)

// resolveSurface folds a QueryPage opts slice down to the effective
// surface label, applying the SurfaceDirect default when no caller passed
// WithSurface. This is the SINGLE resolution seam SR-3.1 mandates:
// QueryPage calls it once per invocation so Task 2's query-log capture
// write reads exactly one resolved value regardless of how many (or few)
// options a binding threaded. The last WithSurface wins if a caller passes
// more than one, matching the standard functional-option override rule.
func resolveSurface(opts []QueryOption) Surface {
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.surface == "" {
		return SurfaceDirect
	}
	return cfg.surface
}

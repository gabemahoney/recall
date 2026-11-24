package core

// The served-modes rule.
//
// ServedQueryModes is the ONE definition of which retrieval modes a
// query path serves. The query availability gate (checkAvailabilityGate)
// and status (the every-caller query_modes_served element, set in
// StatusAudience.scope) both call it, so the two can never disagree. It
// is pure: no I/O, no clock, no reads outside its arguments, so the rule
// stays reviewable as a table, like the availability aggregator's
// matrix.
//
//	deployment kind          query path                           served modes
//	any                      operational, semantic search on      browse, lexical, semantic, hybrid
//	any                      operational, semantic search off     browse, lexical
//	DeploymentConnector      down: embedder only (DB up, no       browse, lexical
//	                         upgrade; EmbedderOnlyOutage)
//	DeploymentConnector      down: database or upgrade            none
//	DeploymentOpen           down: any reason                     none
//	DeploymentConfigError    down: any reason                     none
//	none supplied, unknown   down: any reason                     none (read as open)
//
// Notes on the table:
//
//   - A connector deployment is enforced or disabled alike:
//     the kind, never the visibility decision, decides.
//   - In open mode an embedder outage still refuses every mode
//     together.
//   - Under a config error the mode is undetermined and the caller
//     checks refuse every read anyway (step 1), so nothing is
//     served while the query path is down.
//   - A chunker outage never makes the query path not
//     operational (the aggregator's matrix), so it never removes a mode.
//   - While semantic search is off, sidecars affect neither path; database
//     and upgrade refusals still serve no modes.
//   - Semantic and hybrid need the embedder; browse and lexical never
//     call it. A hybrid query is never run as lexical: an unserved mode
//     is refused, never substituted.

import (
	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/coretype"
)

// ServedQueryModes returns the retrieval modes served for a query in a
// deployment of kind kind while the query path's availability is v (see
// the file comment for the rule). The modes are in the fixed order
// browse, lexical, semantic, hybrid; nil means none is served. The slice
// is new on every call.
//
// kind is the explicitly supplied deployment kind (WithDeploymentKind on
// a query, the resolved deployment on status). The zero kind, and any
// kind other than DeploymentConnector, gets open mode's rule.
func ServedQueryModes(kind DeploymentKind, v availability.QueryVerdict) []coretype.RetrievalMode {
	switch {
	case !v.Refuse && v.SemanticSearchOff:
		return []coretype.RetrievalMode{
			coretype.RetrievalModeBrowse,
			coretype.RetrievalModeLexical,
		}
	case !v.Refuse:
		return []coretype.RetrievalMode{
			coretype.RetrievalModeBrowse,
			coretype.RetrievalModeLexical,
			coretype.RetrievalModeSemantic,
			coretype.RetrievalModeHybrid,
		}
	case !v.SemanticSearchOff && kind == DeploymentConnector && v.EmbedderOnlyOutage:
		return []coretype.RetrievalMode{
			coretype.RetrievalModeBrowse,
			coretype.RetrievalModeLexical,
		}
	default:
		return nil
	}
}

// statusQueryModesServed is the status served-modes element
// (availability.Status.QueryModesServed) for a deployment of kind kind
// and the provider's status st: the modes as wire strings while semantic search
// is off or the query path is degraded, provided the rule still serves a mode.
// It stays absent for operational on paths and database or upgrade refusals.
func statusQueryModesServed(kind DeploymentKind, st availability.Status) []string {
	v := availability.QueryVerdictOf(st)
	if !v.Refuse && !v.SemanticSearchOff {
		return nil
	}
	modes := ServedQueryModes(kind, v)
	if len(modes) == 0 {
		return nil
	}
	out := make([]string, len(modes))
	for i, m := range modes {
		out[i] = string(m)
	}
	return out
}

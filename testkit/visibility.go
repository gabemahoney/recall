package testkit

import "github.com/gabemahoney/recall/internal/core"

// OpenVisibility is the shared open decision for in-process calls to core
// APIs taking a Visibility (docs/architecture/read-path-visibility.md).
// It wraps core.OpenVisibility; no test constructs an open decision itself.
//
// The testkit query runners pass it internally, so their signatures are
// unchanged. WalkAllPages takes the decision as a parameter, so a test can
// walk pages under a restricted decision too.
var OpenVisibility = core.OpenVisibility()

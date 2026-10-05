package testkit

import "github.com/gabemahoney/recall/internal/core"

// OpenVisibility is the one explicit open visibility decision in-process
// suites pass to core.Query, core.QueryPage, core.QueryPageStateDir and
// serve.ForgetSlackChannel (SR-18.2). It wraps core.OpenVisibility; no
// test constructs an open decision itself.
//
// The testkit query runners pass it internally, so their signatures are
// unchanged. WalkAllPages takes the decision as a parameter, so a test can
// walk pages under a restricted decision too.
var OpenVisibility = core.OpenVisibility()

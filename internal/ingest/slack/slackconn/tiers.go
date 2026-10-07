package slackconn

import (
	"sort"
	"time"
)

// Web API methods the connector calls: exactly the methods of the tier
// table.
const (
	MethodAuthTest             = "auth.test"
	MethodConversationsHistory = "conversations.history"
	MethodConversationsReplies = "conversations.replies"
	MethodConversationsMembers = "conversations.members"
	MethodConversationsInfo    = "conversations.info"
	MethodUsersInfo            = "users.info"
	MethodBotsInfo             = "bots.info"
	MethodUsersConversations   = "users.conversations"
)

// RateWindow is the window a tier floor is stated over: Slack's tiers
// are requests per minute.
const RateWindow = time.Minute

// Tier is one Web API method's Slack rate-limit tier.
type Tier struct {
	// Name is Slack's name for the tier ("Tier 3", "Special").
	Name string
	// Floor is the tier's documented floor in requests per RateWindow
	// ("50+ per minute" is 50). The pacer keeps the method at or below
	// it in any window.
	Floor int
}

// SteadyTarget is the steady-state budget target, half the floor
// (SR-5.2). It is a measured budget (the operator's budget measurement
// compares the recorded counts with it); the pacer does not enforce it.
func (t Tier) SteadyTarget() int { return t.Floor / 2 }

// TiersVerified is the date Slack's rate-limit documentation was last
// re-checked for the tier table (SR-5.2): the rate-limits page, the
// May-2025 change notice for non-Marketplace apps and its internal-app
// exemption, and the reference page of every method in the table. The
// operator docs record this date.
const TiersVerified = "2026-10-07"

// tiers is the per-method tier table, verified on TiersVerified against
// https://docs.slack.dev/apis/web-api/rate-limits, the changelog entry
// of 2025-05-29 ("rate-limit-changes-for-non-marketplace-apps") and
// https://docs.slack.dev/reference/methods/<method>. Limits apply per
// method, per workspace, per app.
//
//   - conversations.history and conversations.replies are Tier 3 for an
//     internal customer-built app: the May-2025 cut to 1 request per
//     minute applies only to commercially distributed apps not approved
//     for the Marketplace ("Internal customer-built applications are not
//     impacted by these changes").
//   - auth.test is Special ("hundreds of requests per minute", no number
//     given); its floor here is 100, the Tier 4 floor, which is at or
//     below what the page states.
//
// It is the one place a rate is written down: the pacer, the docs and
// the request accounting read it through TierOf and Tiers. If Slack's
// pages change, re-verify, update this table and TiersVerified
// together, and never raise a floor above what the pages state.
var tiers = map[string]Tier{
	MethodAuthTest:             {Name: "Special", Floor: 100},
	MethodConversationsHistory: {Name: "Tier 3", Floor: 50},
	MethodConversationsReplies: {Name: "Tier 3", Floor: 50},
	MethodConversationsMembers: {Name: "Tier 4", Floor: 100},
	MethodConversationsInfo:    {Name: "Tier 3", Floor: 50},
	MethodUsersInfo:            {Name: "Tier 4", Floor: 100},
	MethodBotsInfo:             {Name: "Tier 3", Floor: 50},
	MethodUsersConversations:   {Name: "Tier 3", Floor: 50},
}

// TierOf returns method's tier, and false for a method the connector
// does not call.
func TierOf(method string) (Tier, bool) {
	t, ok := tiers[method]
	return t, ok
}

// Tiers returns a copy of the tier table, keyed by method.
func Tiers() map[string]Tier {
	out := make(map[string]Tier, len(tiers))
	for m, t := range tiers {
		out[m] = t
	}
	return out
}

// Methods returns every method the connector may call, sorted.
func Methods() []string {
	out := make([]string, 0, len(tiers))
	for m := range tiers {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

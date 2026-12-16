package slackconn

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gabemahoney/recall/internal/ingest"
)

// errorCodeClasses maps Slack's error codes (the `error` of an ok:false
// answer) to the connector error classes. A code not listed is internal:
// a request recall built wrong (invalid_arguments, invalid_cursor, an
// unknown method) or an answer this connector does not expect. A
// method that treats one of its codes as a normal answer (for example
// users.info's user_not_found for a lookup that fails) handles it before
// classification.
var errorCodeClasses = map[string]ingest.ErrorClass{
	// The token: missing, invalid, revoked, expired, of the wrong type
	// or lacking a scope; the account or workspace refusing it.
	"not_authed":                ingest.ClassAuth,
	"invalid_auth":              ingest.ClassAuth,
	"token_revoked":             ingest.ClassAuth,
	"token_expired":             ingest.ClassAuth,
	"account_inactive":          ingest.ClassAuth,
	"missing_scope":             ingest.ClassAuth,
	"not_allowed_token_type":    ingest.ClassAuth,
	"no_permission":             ingest.ClassAuth,
	"org_login_required":        ingest.ClassAuth,
	"team_access_not_granted":   ingest.ClassAuth,
	"two_factor_setup_required": ingest.ClassAuth,
	"ekm_access_denied":         ingest.ClassAuth,

	// One conversation (or thread) cannot be read.
	"channel_not_found":                     ingest.ClassConversationUnavailable,
	"not_in_channel":                        ingest.ClassConversationUnavailable,
	"access_denied":                         ingest.ClassConversationUnavailable,
	"channel_is_limited_access":             ingest.ClassConversationUnavailable,
	"method_not_supported_for_channel_type": ingest.ClassConversationUnavailable,
	"thread_not_found":                      ingest.ClassConversationUnavailable,

	// Slack asked to slow down without an HTTP 429.
	"ratelimited": ingest.ClassRateLimited,

	// Slack itself failed.
	"internal_error":      ingest.ClassSourceUnavailable,
	"fatal_error":         ingest.ClassSourceUnavailable,
	"service_unavailable": ingest.ClassSourceUnavailable,
	"request_timeout":     ingest.ClassSourceUnavailable,
}

// ErrorCodeClasses returns a copy of the Slack error-code mapping:
// each listed code's class. Any other code is internal; an HTTP 5xx or
// a network failure is source_unavailable and an answer that does not
// decode is malformed_source, whatever its body.
// ekm_access_denied and team_access_not_granted have this base auth class
// only on auth.test and users.conversations; other methods are subject-level.
func ErrorCodeClasses() map[string]ingest.ErrorClass {
	out := make(map[string]ingest.ErrorClass, len(errorCodeClasses))
	for k, v := range errorCodeClasses {
		out[k] = v
	}
	return out
}

// classOfCode returns code's class (internal when unlisted).
func classOfCode(code string) ingest.ErrorClass {
	if c, ok := errorCodeClasses[code]; ok {
		return c
	}
	return ingest.ClassInternal
}

// APIError is the cause carried by a failed call's *ingest.Error: the
// method, the HTTP status and Slack's error code. It never holds the
// token or any response content beyond the code.
type APIError struct {
	// Method is the Web API method called.
	Method string
	// Status is the HTTP status answered, or 0 when no answer arrived.
	Status int
	// Code is Slack's error code ("" when none was decoded).
	Code string
	// NeededScope is validated scope metadata for missing_scope only.
	NeededScope string
}

// Error renders the method, status and code.
func (e *APIError) Error() string {
	return fmt.Sprintf("slack %s: status %d: %s", e.Method, e.Status, e.Code)
}

// safeCode returns code when it is a plausible Slack error code (1-64
// of [a-z0-9_]), else a fixed placeholder, so a detail never carries
// arbitrary response text.
func safeCode(code string) string {
	if code == "" || len(code) > 64 {
		return "unrecognized_error"
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			return "unrecognized_error"
		}
	}
	return code
}

// codeError classifies an ok:false answer. An auth-class failure names
// the token's secrets-file key.
func (c *Client) codeError(method string, status int, code string, needed ...json.RawMessage) *ingest.Error {
	code = safeCode(code)
	class := classOfCode(code)
	if (code == "ekm_access_denied" || code == "team_access_not_granted") && method != MethodAuthTest && method != MethodUsersConversations {
		class = ingest.ClassConversationUnavailable
	}
	cause := &APIError{Method: method, Status: status, Code: code}
	if code == "missing_scope" {
		cause.NeededScope = "unrecognized"
		if len(needed) > 0 {
			cause.NeededScope = safeNeededScope(needed[0])
		}
	}
	if class == ingest.ClassAuth {
		return &ingest.Error{Class: class, Detail: fmt.Sprintf("Slack refused the token in secrets-file key %q (%s: %s)", c.tokenKey, method, code), Err: cause}
	}
	return &ingest.Error{Class: class, Detail: method + ": " + code, Err: cause}
}

// safeNeededScope never retains arbitrary response content.
func safeNeededScope(raw json.RawMessage) string {
	var value string
	if json.Unmarshal(raw, &value) != nil || value == "" {
		return "unrecognized"
	}
	for _, scope := range strings.Split(value, ",") {
		if scope == "" {
			return "unrecognized"
		}
		for _, ch := range scope {
			if !(ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == ':' || ch == '.' || ch == '_') {
				return "unrecognized"
			}
		}
	}
	return value
}

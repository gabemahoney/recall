package ingest

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ErrorClass is the closed set of connector failure classes (SR-4.3).
// The set is exactly the six constants below; ErrorClasses lists them.
// Health, ingest state and membership snapshots store these strings.
type ErrorClass string

const (
	// ClassAuth: the source refused the connector's credentials.
	ClassAuth ErrorClass = "auth"
	// ClassRateLimited: the source asked the connector to slow down.
	// Error.RetryAfter carries the source's retry instruction, if any.
	ClassRateLimited ErrorClass = "rate_limited"
	// ClassConversationUnavailable: one conversation cannot be read
	// (for example it was archived or access to it was removed).
	ClassConversationUnavailable ErrorClass = "conversation_unavailable"
	// ClassSourceUnavailable: the source as a whole cannot be read
	// (for example a missing file or an unreachable service).
	ClassSourceUnavailable ErrorClass = "source_unavailable"
	// ClassMalformedSource: the source returned data the connector
	// refuses. Error.Line carries a 1-based line number where the
	// source has lines.
	ClassMalformedSource ErrorClass = "malformed_source"
	// ClassInternal: anything else, including a recall-side failure
	// and any error that is not an *Error.
	ClassInternal ErrorClass = "internal"
)

// ErrorClasses returns the closed class set, in a fixed order.
func ErrorClasses() []ErrorClass {
	return []ErrorClass{
		ClassAuth,
		ClassRateLimited,
		ClassConversationUnavailable,
		ClassSourceUnavailable,
		ClassMalformedSource,
		ClassInternal,
	}
}

// Valid reports whether c is one of the six classes.
func (c ErrorClass) Valid() bool {
	switch c {
	case ClassAuth, ClassRateLimited, ClassConversationUnavailable,
		ClassSourceUnavailable, ClassMalformedSource, ClassInternal:
		return true
	}
	return false
}

// Error is a classified connector failure.
type Error struct {
	// Class is one of the closed classes. An invalid class counts as
	// ClassInternal.
	Class ErrorClass
	// Line is a 1-based line number in the source, or 0 for none.
	Line int
	// RetryAfter is the source's retry instruction for
	// ClassRateLimited, or 0 for none.
	RetryAfter time.Duration
	// Detail is a short operator-facing detail recorded in health. It
	// must never carry message-derived data (message text, names).
	Detail string
	// Err is the underlying cause, for logs. It is not recorded in
	// health.
	Err error
}

// Error renders the class, the health detail and the cause.
func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("connector: ")
	b.WriteString(string(e.class()))
	if d := e.HealthDetail(); d != "" {
		b.WriteString(": ")
		b.WriteString(d)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Err }

// HealthDetail is the detail recorded with the class in health and
// status: the line ("line 12"), the retry hint ("retry after 30s") and
// Detail, joined by "; ". Empty when there is none.
func (e *Error) HealthDetail() string {
	var parts []string
	if e.Line > 0 {
		parts = append(parts, healthDetailLinePrefix+strconv.Itoa(e.Line))
	}
	if e.RetryAfter > 0 {
		parts = append(parts, "retry after "+e.RetryAfter.String())
	}
	if e.Detail != "" {
		parts = append(parts, e.Detail)
	}
	return strings.Join(parts, healthDetailSeparator)
}

// healthDetailLinePrefix starts a health detail that carries a line
// (HealthDetail writes it, HealthDetailLine reads it).
const healthDetailLinePrefix = "line "

// healthDetailSeparator joins the parts of a health detail.
const healthDetailSeparator = "; "

// HealthDetailLine returns the 1-based source line a health detail
// written by HealthDetail carries ("line 12" or "line 12; <reason>"),
// or 0 when it carries none. It is HealthDetail's reader: status shows
// the line of a malformed_source instance from the stored detail
// without showing the detail's free text.
func HealthDetailLine(detail string) int {
	rest, ok := strings.CutPrefix(detail, healthDetailLinePrefix)
	if !ok {
		return 0
	}
	if i := strings.Index(rest, healthDetailSeparator); i >= 0 {
		rest = rest[:i]
	}
	n, err := strconv.Atoi(rest)
	if err != nil || n <= 0 || strconv.Itoa(n) != rest {
		return 0
	}
	return n
}

func (e *Error) class() ErrorClass {
	if e.Class.Valid() {
		return e.Class
	}
	return ClassInternal
}

// NewError returns an *Error of the given class with a formatted
// Detail.
func NewError(class ErrorClass, format string, args ...any) *Error {
	return &Error{Class: class, Detail: fmt.Sprintf(format, args...)}
}

// ClassOf returns the class of err: the class of the first *Error in
// its chain, or ClassInternal for any other non-nil error. A nil err
// returns "".
func ClassOf(err error) ErrorClass {
	if err == nil {
		return ""
	}
	var ce *Error
	if errors.As(err, &ce) {
		return ce.class()
	}
	return ClassInternal
}

// HealthDetailOf returns the health detail of the first *Error in
// err's chain, or "" when there is none. The text of any other error
// is never used as a health detail, because it may carry source data.
func HealthDetailOf(err error) string {
	var ce *Error
	if errors.As(err, &ce) {
		return ce.HealthDetail()
	}
	return ""
}

// Package slack holds the Slack message mapping shared by recall's Slack
// code. The Slack connector (the slackconn subpackage) uses the
// message-level helpers: the closed skip list (IsSkippedMessage), the
// external ID (ExternalID) and ts parsing (ParseTS). The eval harness and
// the backlog perf tool map whole messages to ingest.Events through
// MapNewMessage. See mapping.go for the canonical shape and its callers.
//
// Like every ingest package, this one never imports internal/store; see
// internal/ingest.
package slack

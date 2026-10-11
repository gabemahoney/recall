package core

import "context"

// SetTopicStagedCheckHook installs f as the staged add's checks-step hook and
// returns a func that restores the previous one.
func SetTopicStagedCheckHook(f func(ctx context.Context)) (restore func()) {
	prev := topicStagedCheckHook
	topicStagedCheckHook = f
	return func() { topicStagedCheckHook = prev }
}

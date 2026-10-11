package core

import "context"

// SetTopicStagedCheckHook installs f as the staged add's checks-step hook and
// returns a func that restores the previous one.
func SetTopicStagedCheckHook(f func(ctx context.Context)) (restore func()) {
	prev := topicStagedCheckHook
	topicStagedCheckHook = f
	return func() { topicStagedCheckHook = prev }
}

// SetTopicsStatusHook installs f as the Topic status block's read hook and
// returns a func that restores the previous one. f runs first inside the
// bounded probe: an error fails the read, blocking past the probe deadline
// overruns it, and a panic is recovered; each omits the block.
func SetTopicsStatusHook(f func(ctx context.Context) error) (restore func()) {
	prev := topicsStatusHook
	topicsStatusHook = f
	return func() { topicsStatusHook = prev }
}

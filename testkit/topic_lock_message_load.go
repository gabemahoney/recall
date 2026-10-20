//go:build release

package testkit

import (
	"context"
	"errors"
	"sync"
)

// TopicLockMessageLoadResult records successful queries and all query, timeout
// and session-close failures. Read its fields only after joining the load.
type TopicLockMessageLoadResult struct {
	Queries  int
	Failures int
	Err      error
}

// StartTopicLockMessageLoad starts SR-16.2's message queries with an independent
// TopicPerfCallTimeout per call. The ready channel reports the first query's
// result. The caller must invoke join on shutdown, including fixture expiry:
// join prevents another query, waits for the in-flight query and closes the
// session. It is safe to call repeatedly and never cancels an in-flight query.
func StartTopicLockMessageLoad(fixture context.Context, query func(context.Context) error, closeSession func() error) (result *TopicLockMessageLoadResult, ready <-chan error, join func()) {
	result = &TopicLockMessageLoadResult{}
	load := context.WithoutCancel(fixture)
	loop, stop := context.WithCancel(load)
	done, firstResult := make(chan struct{}), make(chan error, 1)
	go func() {
		defer close(done)
		defer func() {
			if err := closeSession(); err != nil {
				result.Failures++
				result.Err = errors.Join(result.Err, err)
			}
		}()
		first := true
		for loop.Err() == nil {
			call, cancel := context.WithTimeout(load, TopicPerfCallTimeout)
			err := query(call)
			cancel()
			if err != nil {
				result.Failures++
				result.Err = errors.Join(result.Err, err)
			} else {
				result.Queries++
			}
			if first {
				firstResult <- err
				first = false
			}
			if err != nil {
				return
			}
		}
	}()
	var once sync.Once
	join = func() { once.Do(stop); <-done }
	return result, firstResult, join
}

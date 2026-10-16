package store

// Topic write notifications carry no content. Each subscriber retains one
// wake until consumed; multiple visible commits coalesce without delaying a
// writer. The transaction runner sends only after a visible commit succeeds.

type topicWriteSubscribers struct {
	wakes []chan struct{}
}

// SubscribeTopicWrites subscribes to this Store's visible Topic commits.
// The returned cancel function is idempotent. Cancellation removes the
// subscription without closing its channel, so an already-started notifier
// can finish safely. There is no subscriber unless a caller requests one.
func (s *Store) SubscribeTopicWrites() (<-chan struct{}, func()) {
	wake := make(chan struct{}, 1)
	s.topicWriteMu.Lock()
	next := &topicWriteSubscribers{}
	if previous := s.topicWrites.Load(); previous != nil {
		next.wakes = append(next.wakes, previous.wakes...)
	}
	next.wakes = append(next.wakes, wake)
	s.topicWrites.Store(next)
	s.topicWriteMu.Unlock()
	return wake, func() {
		s.topicWriteMu.Lock()
		defer s.topicWriteMu.Unlock()
		next := &topicWriteSubscribers{}
		if previous := s.topicWrites.Load(); previous != nil {
			for _, subscribed := range previous.wakes {
				if subscribed != wake {
					next.wakes = append(next.wakes, subscribed)
				}
			}
		}
		s.topicWrites.Store(next)
	}
}

func (s *Store) notifyTopicWrite() {
	if subscribers := s.topicWrites.Load(); subscribers != nil {
		for _, wake := range subscribers.wakes {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}
}

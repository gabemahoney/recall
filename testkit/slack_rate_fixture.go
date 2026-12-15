package testkit

// Rolling-window observations shared by Slack client and scheduler tests.

import "time"

// MaxInRollingWindow returns the largest number of times in any half-open
// window [t, t+w). times must be sorted.
func MaxInRollingWindow(times []time.Time, w time.Duration) int {
	best, j := 0, 0
	for i := range times {
		for j < len(times) && times[j].Before(times[i].Add(w)) {
			j++
		}
		if j-i > best {
			best = j - i
		}
	}
	return best
}

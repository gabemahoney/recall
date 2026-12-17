package serve

import (
	"os"
	"strconv"
	"time"

	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
)

// SlackStartWaitEnvVar names the test seam that shortens only Slack client
// creation waiting. It is a positive whole number of milliseconds in base 10,
// at most slackconn.RateWindow. Unset, empty, malformed or out-of-range values
// silently keep the production wait. The scheduler reads it once at construction.
const SlackStartWaitEnvVar = "RECALL_SLACK_START_WAIT_MS"

// slackStartWaitFromEnv returns zero when no override applies; the client
// interprets zero as its production creation wait.
func slackStartWaitFromEnv() time.Duration {
	n, err := strconv.ParseInt(os.Getenv(SlackStartWaitEnvVar), 10, 64)
	if err != nil || n <= 0 || n > slackconn.RateWindow.Milliseconds() {
		return 0
	}
	return time.Duration(n) * time.Millisecond
}

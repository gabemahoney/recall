package supervise

// Tests the inner unit timeout for an explicit stop while its user manager
// remains alive. The enclosing manager's reboot/logout deadline is outside
// this check. No process or manager is started.

import (
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	_ "github.com/gabemahoney/recall/testkit/proctmp"
)

func TestServiceExplicitStopTimeoutCoversStopBounds(t *testing.T) {
	var timeout time.Duration
	for _, line := range strings.Split(string(deploy.ServiceUnitTemplate()), "\n") {
		if value, ok := strings.CutPrefix(line, "TimeoutStopSec="); ok {
			var err error
			timeout, err = time.ParseDuration(value)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	// Stop first waits for the supervisor, then may escalate and wait
	// again, then stops every recorded child serially. Use the production
	// grace even if this test binary was built with a shortened test grace.
	bound := 2*(serviceClientTimeout+serviceClientWaitDelay) + DefaultStopGrace + killWait + supervisorStopMargin + killWait +
		time.Duration(len(SupervisedChildren()))*(DefaultStopGrace+killWait)
	if timeout <= bound+controlPollInterval {
		t.Fatalf("unit stop timeout %s must exceed stop wait budget %s with scheduling margin", timeout, bound)
	}
}

package serve

// Test-only access to worker stop budgets and captured Credential names.

import (
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
)

// ConnectorHealthWithCredentials supplies D-1's captured private view to an
// external-package test, without extending production configuration or APIs.
func ConnectorHealthWithCredentials(s *store.Store, configured map[string][]string) availability.ConnectorHealthSource {
	c := connectorHealthSource{store: s, configured: make(map[string]connectorInstanceView)}
	for name, keys := range configured {
		c.enabled = append(c.enabled, name)
		c.configured[name] = connectorInstanceView{credentials: append([]string(nil), keys...)}
	}
	sort.Strings(c.enabled)
	return c
}

// SetWorkerStopTimeout sets the per-worker Stop budget Close applies.
// A Runtime built as a literal in a test has a zero budget, under which
// Close would give every worker an already-expired Stop context.
func SetWorkerStopTimeout(rt *Runtime, d time.Duration) { rt.workerStopTimeout = d }

// WithWorkerStopTimeout lets shared testkit setup apply the test-only stop budget.
func WithWorkerStopTimeout(d time.Duration) RuntimeOption {
	return func(rt *Runtime) { rt.workerStopTimeout = d }
}

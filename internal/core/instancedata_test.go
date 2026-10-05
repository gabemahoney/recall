package core_test

// Scope: the instance-data seam core.InstanceDataStateDir (SR-1.1,
// SR-3.1), through which the bindings and serve learn which connector
// instances hold data without importing internal/store: it reports the
// instances of a state directory's database and surfaces the probe's
// errors.
//
// Not here: what counts as instance data, the read-only and no-create
// guarantees and pre-connector schemas (internal/store/readonly_test.go
// and internal/store/instancedata_test.go).

import (
	"context"
	"reflect"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

func TestInstanceDataStateDir_ReportsTheStateDirectorysInstances(t *testing.T) {
	ctx := context.Background()
	state := testkit.PrepareConnectorInstanceData(t)

	got, err := core.InstanceDataStateDir(ctx, state.StateDir)
	if err != nil {
		t.Fatalf("InstanceDataStateDir: %v", err)
	}
	if want := []string{state.Instance}; !reflect.DeepEqual(got, want) {
		t.Fatalf("InstanceDataStateDir = %v, want %v", got, want)
	}

	if got, err := core.InstanceDataStateDir(ctx, ""); err == nil {
		t.Fatalf("InstanceDataStateDir(\"\") = %v, want an error", got)
	}
}

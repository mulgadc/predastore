package predastore_test

import (
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob/engine"
)

// setRetainedSweepInterval shortens the engine's retained sweep for one serial
// test. Register it before the host starts, so the restore runs after the host
// has stopped and no compactor still reads the value.
func setRetainedSweepInterval(t *testing.T, d time.Duration) {
	t.Helper()
	prev := engine.RetainedSweepInterval
	engine.RetainedSweepInterval = d
	t.Cleanup(func() { engine.RetainedSweepInterval = prev })
}

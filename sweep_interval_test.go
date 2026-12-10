package predastore_test

import (
	"time"

	"github.com/mulgadc/predastore/internal/blob/engine"
)

// Deferred-shard reconciliation runs only on the retained sweep tick. At the
// production 15 s, TestHostRetiresDeferredShardThroughRaft took 21 s; at 1 s
// it took 4.5 s (Xeon Gold 6148, 8 vCPU, with coverage).
func init() {
	engine.RetainedSweepInterval = time.Second
}

package frozenholder_test

import (
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/transport"
)

// A PUT on a frozen pooled connection took the idle timeout plus at most 14 ms,
// and a dial to a frozen holder took the handshake timeout, under -cover and
// -race on an 8 vCPU Xeon Gold 6148. 2 s keeps both far above that overhead.
func init() {
	transport.SetShortMaxIdleTimeout(2 * time.Second)
	transport.SetDialHandshakeIdleTimeout(2 * time.Second)
}

// After a pause the gate reaches the holder again only on its next loss probe,
// whose backoff does not shrink with the idle timeout. Under -race, 2 s failed
// 5 of 6 runs, 4 s failed 1 of 8, and 5 s passed 24 of 24.
const quietHolderIdleTimeout = 5 * time.Second

// setShortMaxIdleTimeout sets the idle timeout for one test. Call it before the
// cluster starts, so the cluster stops before the old value comes back.
func setShortMaxIdleTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	t.Cleanup(transport.SetShortMaxIdleTimeout(d))
}

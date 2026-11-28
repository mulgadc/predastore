package reaper

import (
	"bytes"
	"context"
	"encoding/gob"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/handlers"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/require"
)

var ifNoneMatch = http.Header{"If-None-Match": {"*"}}

// pauseAt holds the first reaper call of op, and every call after it, until
// the returned resume is called. reached closes when the first one arrives.
func (g *intentGate) pauseAt(op string) (reached <-chan struct{}, resume func()) {
	at, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	g.rb.mu.Lock()
	g.rb.before = func(called string) {
		if called == op {
			once.Do(func() { close(at) })
			<-release
		}
	}
	g.rb.mu.Unlock()
	var released sync.Once
	return at, func() { released.Do(func() { close(release) }) }
}

// passInBackground runs one pass and answers its error when it ends.
func (g *intentGate) passInBackground() <-chan error {
	done := make(chan error, 1)
	go func() { done <- g.svc.Pass(context.Background()) }()
	return done
}

// A pass reads an aborted intent and pauses before it aborts the shards. The
// gate restarts with its clock back at the moment of the aborted write, and a
// new write of the key publishes before its shard commit. The pass then
// aborts the old epoch, and the new body still reads back.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_ARestartBehindTheClockCannotReuseTheEpochOfAnAbortedIntent(t *testing.T) {
	g := newIntentGate(t)
	at := time.Now()
	g.restart(func() time.Time { return at })
	g.wb.abortFails = map[config.NodeID]bool{g.owners("lock")[0]: true}
	g.wm.setHook(func(n int, next txnFunc) (meta.TxnOutcome, []meta.TxnValue, error) {
		if n == 1 {
			return meta.TxnUnknown, nil, meta.ErrTxnUnknown
		}
		return next()
	})
	rr := g.condPut("lock", body1, ifNoneMatch)
	require.NotEqual(t, http.StatusOK, rr.Code, "setup: the first write must fail")
	_, old, _ := g.onlyIntent()
	require.Equal(t, handlers.IntentAborted, old.State, "setup: the first write must leave an aborted intent")
	g.wb.abortFails = nil

	reached, resume := g.pauseAt("abort")
	defer resume()
	passed := g.passInBackground()
	<-reached

	g.restart(func() time.Time { return at })
	published := make(chan struct{})
	var once sync.Once
	g.wm.setHook(func(_ int, next txnFunc) (meta.TxnOutcome, []meta.TxnValue, error) {
		outcome, current, err := next()
		if outcome == meta.TxnApplied {
			once.Do(func() { close(published) })
		}
		return outcome, current, err
	})
	g.wb.commitGate = make(chan struct{})
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- g.condPut("lock", body2, ifNoneMatch) }()
	select {
	case <-published:
	case rr := <-done:
		resume()
		<-passed
		t.Fatalf("the new write ended before it published: %d %s", rr.Code, rr.Body.String())
	}

	resume()
	require.NoError(t, <-passed)
	close(g.wb.commitGate)
	rr = <-done

	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	g.requireBody("lock", body2)
}

// A release without a ceiling can leave a deleted: row that names an epoch
// of this gate ahead of its clock. The upgraded gate starts with no row and
// writes another key, the clock reaches the row's epoch, and the reclaim of
// the row pauses across the first recreate of its key. The recreate reads back.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_AnUpgradedGateStartsAboveALegacyTombstoneThatLeadsItsClock(t *testing.T) {
	g := newIntentGate(t)
	clock := &testClock{now: time.Now()}
	g.restart(clock.Now)
	lead := clock.Now().Add(time.Second)
	// Milliseconds, then the node, then a zero sequence: the epoch layout.
	legacy := uint64(lead.UnixMilli())<<20 | 99<<10
	owners := g.owners("lock")
	var row bytes.Buffer
	require.NoError(t, gob.NewEncoder(&row).Encode(handlers.DeletedObjectInfo{
		Bucket: "bkt", Key: "lock", ObjectHash: model.ObjectHash("bkt", "lock"), DeletedAt: clock.Now().Unix(),
		WriteEpoch: legacy, DataShardNodes: owners[:2], ParityNodes: owners[2:],
	}))
	require.NoError(t, g.store.Put(context.Background(),
		handlers.TableKey(model.TableObjects, handlers.DeletedObjectPrefix+"bkt/lock"), row.Bytes()))

	g.mustPut("other", body1)
	clock.set(lead)
	reached, resume := g.pauseAt("delete")
	defer resume()
	passed := g.passInBackground()
	<-reached

	g.mustPut("lock", body2)
	resume()
	require.NoError(t, <-passed)

	g.requireBody("lock", body2)
}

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

// legacyEpoch is an epoch an earlier release minted for this gate's node at
// ms with sequence zero: no bit 63, then milliseconds, node and sequence.
func legacyEpoch(ms int64) uint64 { return uint64(ms)<<20 | 99<<10 }

// putLegacyTombstone stores a deleted: row an earlier release wrote for key,
// naming epoch and the key's owners.
func (g *intentGate) putLegacyTombstone(key string, epoch uint64, deletedAt time.Time) {
	g.t.Helper()
	owners := g.owners(key)
	var row bytes.Buffer
	require.NoError(g.t, gob.NewEncoder(&row).Encode(handlers.DeletedObjectInfo{
		Bucket: "bkt", Key: key, ObjectHash: model.ObjectHash("bkt", key), DeletedAt: deletedAt.Unix(),
		WriteEpoch: epoch, DataShardNodes: owners[:2], ParityNodes: owners[2:],
	}))
	require.NoError(g.t, g.store.Put(context.Background(),
		handlers.TableKey(model.TableObjects, handlers.DeletedObjectPrefix+"bkt/"+key), row.Bytes()))
}

// An earlier release can leave a deleted: row that names an epoch of this
// gate's node ahead of its clock. The upgraded gate starts with no row and
// writes another key, the clock reaches the row's millisecond, and the
// reclaim of the row pauses across the first recreate of its key. The
// recreate's epoch differs from the row's, so the recreate reads back.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_AnUpgradedGatesRecreateSurvivesALegacyTombstoneThatLeadsItsClock(t *testing.T) {
	g := newIntentGate(t)
	clock := &testClock{now: time.Now()}
	g.restart(clock.Now)
	lead := clock.Now().Add(time.Second)
	g.putLegacyTombstone("lock", legacyEpoch(lead.UnixMilli()), clock.Now())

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

// A legacy object whose placement epoch leads the gate's clock is deleted
// after the gate starts, with a shard node down, so the delete leaves a
// tombstone naming that epoch. The reclaim sees no placement and pauses; the
// recreate at the tombstone's millisecond answers 200; the reclaim resumes,
// and the recreate reads back.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_ATombstoneWrittenAfterStartForALegacyObjectSparesTheRecreate(t *testing.T) {
	g := newIntentGate(t)
	clock := &testClock{now: time.Now()}
	g.restart(clock.Now)
	g.mustPut("other", body1)

	g.mustPut("lock", body1)
	lead := clock.Now().Add(time.Second)
	legacy := legacyEpoch(lead.UnixMilli())
	hash := model.ObjectHash("bkt", "lock")
	liveKey := handlers.TableKey(model.TableObjects, string(hash[:]))
	raw, err := g.store.Get(context.Background(), liveKey)
	require.NoError(t, err)
	place, err := handlers.DecodePlacement(raw)
	require.NoError(t, err)
	place.WriteEpoch = legacy
	raw, err = handlers.EncodePlacement(place)
	require.NoError(t, err)
	require.NoError(t, g.store.Put(context.Background(), liveKey, raw))

	g.rb.setDown(g.owners("lock")[0], true)
	rr := g.serve(handlers.DeleteObject(g.store, g.rb, g.cache, g.cfg), http.MethodDelete, "lock", nil, nil)
	require.Equal(t, http.StatusNoContent, rr.Code, "delete: %s", rr.Body.String())
	g.rb.setDown(g.owners("lock")[0], false)
	tombstone := handlers.TableKey(model.TableObjects, handlers.DeletedObjectKey("bkt", "lock", hash, legacy))
	_, err = g.store.Get(context.Background(), tombstone)
	require.NoError(t, err, "setup: the delete must leave a tombstone naming the legacy epoch")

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

// Two reapers reclaim one legacy tombstone. The first sees no placement and
// pauses before its shard deletes; the second reclaims the row. The gate then
// recreates the key at the tombstone's millisecond, and the first reaper
// resumes. The recreate reads back.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_TwoReapersOfALegacyTombstoneSpareTheRecreate(t *testing.T) {
	g := newIntentGate(t)
	clock := &testClock{now: time.Now()}
	g.restart(clock.Now)
	lead := clock.Now().Add(time.Second)
	legacy := legacyEpoch(lead.UnixMilli())
	g.putLegacyTombstone("lock", legacy, clock.Now())
	g.mustPut("other", body1)

	other, err := New(Config{
		Meta: g.rm, Blob: &reaperBlob{Client: g.bc}, Workers: 1, PageSize: 2,
		IntentMaxAge: testIntentAge, Now: g.clock.Now,
	})
	require.NoError(t, err)

	reached, resume := g.pauseAt("delete")
	defer resume()
	passed := g.passInBackground()
	<-reached
	require.NoError(t, other.Pass(context.Background()))
	_, err = g.store.Get(context.Background(),
		handlers.TableKey(model.TableObjects, handlers.DeletedObjectPrefix+"bkt/lock"))
	require.ErrorIs(t, err, meta.ErrNotFound, "setup: the second reaper must remove the row")

	clock.set(lead)
	g.mustPut("lock", body2)
	resume()
	require.NoError(t, <-passed)

	g.requireBody("lock", body2)
}

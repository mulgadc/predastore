package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noNodeDown names no shard position, for a flakyPutBlob with every node up.
const noNodeDown = 99

// assertFullWidth checks that every position of the object is published at
// the record's epoch.
func (f writeFixture) assertFullWidth(t *testing.T, objectHash [32]byte, place ObjectToShardNodes) {
	t.Helper()
	f.bc.mu.Lock()
	defer f.bc.mu.Unlock()
	for i := range f.cfg.TotalShards() {
		shard, ok := f.bc.shards[shardID{key: objectHash, index: uint32(i)}] //nolint:gosec // G115: small test index.
		require.True(t, ok, "shard %d is not published", i)
		assert.Equal(t, place.WriteEpoch, shard.epoch, "shard %d", i)
	}
}

func TestAShardLostToAClosedConnectionIsSentAgainAtTheFloor(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	bc := newFlakyPutBlob(f.bc, noNodeDown, 1, 1)
	bc.midBody = true
	want := randomBytes(t, chunkObjectSize)

	place, written, err := f.writeVia(context.Background(), bc, "k", want)

	require.NoError(t, err)
	assert.Equal(t, 3, written.landedCount(), "a holder that was only slow gets its shard")
	assert.False(t, written.degraded())
	assert.Equal(t, 2, bc.putsOn(1), "the shard is sent once more, and no more")
	objectHash := model.ObjectHash("b", "k")
	bc.assertSentTo(t, 1, objectHash, place)
	f.assertFullWidth(t, objectHash, place)
	got, _, err := readObject(context.Background(), f.bc, f.cfg, "b", "k", place, place.Size, 0)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestAHolderThatStaysDownGivesADegradedAckAfterOneResend(t *testing.T) {
	t.Parallel()

	f, rounds := retryFixture()
	bc := newFlakyPutBlob(f.bc, noNodeDown, 1, 4)
	bc.midBody = true

	_, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.NoError(t, err, "a write at its floor is acknowledged")
	assert.Equal(t, 2, written.landedCount())
	assert.True(t, written.degraded())
	assert.Equal(t, 2, bc.putsOn(1), "a write at its floor sends a lost shard once more, not again")
	assert.Equal(t, int64(1), rounds.Load())
}

func TestAStalledResendAtTheFloorIsBounded(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	bc := newFlakyPutBlob(f.bc, noNodeDown, 1, 1)
	bc.midBody = true
	bc.afterFaults = "stall"

	type outcome struct {
		written writeResult
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		_, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))
		done <- outcome{written, err}
	}()

	// The request never ends, so only the resend bound can end the stall.
	select {
	case got := <-done:
		require.NoError(t, got.err)
		assert.Equal(t, 2, got.written.landedCount())
		assert.True(t, got.written.degraded())
		assert.Equal(t, 2, bc.putsOn(1))
	case <-time.After(time.Minute):
		t.Fatal("a stalled resend held the write past its bound")
	}
}

func TestNoResendAtTheFloorForADialFailure(t *testing.T) {
	t.Parallel()

	f, rounds := retryFixture()
	bc := newFlakyPutBlob(f.bc, noNodeDown, 1, 1)

	_, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.NoError(t, err)
	assert.Equal(t, 2, written.landedCount())
	assert.Equal(t, 1, bc.putsOn(1), "a node that refused the dial is down, not slow")
	assert.Zero(t, rounds.Load())
}

func TestPutObjectLandsFullWidthAfterAClosedConnection(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	bc := newFlakyPutBlob(f.bc, noNodeDown, 1, 1)
	bc.midBody = true
	w := httptest.NewRecorder()

	PutObject(f.mc, bc, f.ring, testCache(), f.cfg).
		ServeHTTP(w, objectPut("k", randomBytes(t, chunkObjectSize)))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Empty(t, w.Header().Get(degradedWriteHeader), "the write is full width")
	assert.Equal(t, 2, bc.putsOn(1))
}

package handlers

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/gate/placement"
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
		shard, ok := f.bc.shards[shardID{key: objectHash, index: uint32(i)}]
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
	assert.Zero(t, rounds.Load(), "the resend does not wait")
}

func TestAStalledResendAtTheFloorIsBounded(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	f.cfg.shortWriteResendTimeout = 50 * time.Millisecond
	bc := newFlakyPutBlob(f.bc, noNodeDown, 1, 1)
	bc.midBody = true
	bc.afterFaults = "stall"

	type outcome struct {
		written writeResult
		err     error
	}
	body := randomBytes(t, chunkObjectSize)
	done := make(chan outcome, 1)
	go func() {
		_, written, err := f.writeVia(context.Background(), bc, "k", body)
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

func TestAClosedConnectionAboveTheFloorIsSentAgain(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(3, 2)
	f.cfg.DegradedWrites = true
	require.Equal(t, 3, f.cfg.MinShards())
	bc := newFlakyPutBlob(f.bc, noNodeDown, 1, 1)
	bc.midBody = true

	place, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.NoError(t, err)
	assert.Equal(t, 5, written.landedCount(), "4 of 5 is above the floor and still short")
	assert.Equal(t, 2, bc.putsOn(1))
	f.assertFullWidth(t, model.ObjectHash("b", "k"), place)
}

func TestAClosedHandoffConnectionIsSentAgainToTheHandoffNode(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	f.cfg.HintedHandoff = true
	f.ring = placement.NewRing([]config.NodeID{1, 2, 3, 4})
	objectHash := model.ObjectHash("b", "k")
	spare := handoffNode(f.ring, f.cfg, objectHash)
	require.NotZero(t, spare)
	nodes, err := f.ring.Nodes(objectHash, 3)
	require.NoError(t, err)
	bc := &handoffPutBlob{fakeBlob: f.bc, owner: nodes[0], spare: spare, spareFails: 1,
		puts: map[config.NodeID]int{}, commitTo: map[uint32]config.NodeID{}}

	_, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.NoError(t, err)
	assert.Equal(t, 3, written.landedCount())
	assert.Equal(t, 1, bc.puts[nodes[0]], "the owner refused the dial: it is down, not slow")
	assert.Equal(t, 2, bc.puts[spare], "the handoff node's connection closed, so it gets the resend")
	assert.Equal(t, []int{0}, written.handoff)
	assert.Equal(t, spare, bc.commitTo[0])
}

// stalledCommitBlob is a flakyPutBlob whose Commit of one position waits until
// its context ends, as a node that takes the shard and then stalls does. It
// records the deadline each Put and Commit of that position carried.
type stalledCommitBlob struct {
	*flakyPutBlob

	index uint32

	mu              sync.Mutex
	putDeadlines    []time.Time
	commitDeadlines []time.Time
}

func (b *stalledCommitBlob) Put(ctx context.Context, node config.NodeID, req blob.PutRequest, body io.Reader) (*blob.PutResponse, error) {
	if req.Index == b.index {
		deadline, _ := ctx.Deadline()
		b.mu.Lock()
		b.putDeadlines = append(b.putDeadlines, deadline)
		b.mu.Unlock()
	}

	return b.flakyPutBlob.Put(ctx, node, req, body)
}

func (b *stalledCommitBlob) Commit(ctx context.Context, node config.NodeID, req blob.CommitRequest) (bool, error) {
	if req.Index == b.index {
		deadline, _ := ctx.Deadline()
		b.mu.Lock()
		b.commitDeadlines = append(b.commitDeadlines, deadline)
		b.mu.Unlock()
		<-ctx.Done()

		return false, ctx.Err()
	}

	return b.flakyPutBlob.Commit(ctx, node, req)
}

var _ BlobClient = (*stalledCommitBlob)(nil)

func TestAStalledCommitOfAResentShardIsBounded(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	f.cfg.shortWriteResendTimeout = 50 * time.Millisecond
	flaky := newFlakyPutBlob(f.bc, noNodeDown, 1, 1)
	flaky.midBody = true
	bc := &stalledCommitBlob{flakyPutBlob: flaky, index: 1}

	type outcome struct {
		written writeResult
		err     error
	}
	body := randomBytes(t, chunkObjectSize)
	done := make(chan outcome, 1)
	go func() {
		_, written, err := f.writeVia(context.Background(), bc, "k", body)
		done <- outcome{written, err}
	}()

	// The request never ends, so only the resend deadline can end the commit.
	select {
	case got := <-done:
		require.NoError(t, got.err)
		assert.Equal(t, 2, flaky.putsOn(1), "the resend landed")
		assert.Equal(t, 2, got.written.committed)
		assert.True(t, got.written.degraded())
		bc.mu.Lock()
		defer bc.mu.Unlock()
		require.Len(t, bc.putDeadlines, 2)
		require.Len(t, bc.commitDeadlines, 1, "the resent shard is committed")
		assert.True(t, bc.putDeadlines[0].IsZero(), "the first pass has no added deadline")
		require.False(t, bc.putDeadlines[1].IsZero())
		assert.Equal(t, bc.putDeadlines[1], bc.commitDeadlines[0], "the resend's Put and Commit share one deadline")
	case <-time.After(time.Minute):
		t.Fatal("a stalled commit of a resent shard held the write past its bound")
	}
}

// stalledAbortBlob is a fakeBlob whose Abort records its request and
// deadline, then waits until its context ends.
type stalledAbortBlob struct {
	*fakeBlob

	mu        sync.Mutex
	node      config.NodeID
	req       blob.CommitRequest
	deadline  time.Time
	hasCalled bool
}

func (b *stalledAbortBlob) Abort(ctx context.Context, node config.NodeID, req blob.CommitRequest) error {
	deadline, _ := ctx.Deadline()
	b.mu.Lock()
	b.node, b.req, b.deadline, b.hasCalled = node, req, deadline, true
	b.mu.Unlock()
	<-ctx.Done()

	return ctx.Err()
}

var _ BlobClient = (*stalledAbortBlob)(nil)

func TestAStalledAbortOfAResentShardIsBounded(t *testing.T) {
	t.Parallel()

	bc := &stalledAbortBlob{fakeBlob: newFakeBlob()}
	written := writeResult{
		landed:   []bool{false, true, false},
		holders:  []config.NodeID{1, 2, 3},
		resent:   []int{1},
		resentBy: time.Now().Add(50 * time.Millisecond),
	}
	place := ObjectToShardNodes{WriteEpoch: 1}

	done := make(chan struct{})
	go func() {
		abortShards(context.Background(), bc, model.ObjectHash("b", "k"), place, written)
		close(done)
	}()

	// The request never ends, so only the resend deadline can end the abort.
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("a stalled abort of a resent shard held the request past its bound")
	}
	bc.mu.Lock()
	defer bc.mu.Unlock()
	require.True(t, bc.hasCalled, "the resent shard is aborted")
	assert.Equal(t, config.NodeID(2), bc.node)
	assert.Equal(t, blob.CommitRequest{Key: model.ObjectHash("b", "k"), Index: 1, Epoch: 1}, bc.req)
	assert.Equal(t, written.resentBy, bc.deadline, "the abort keeps the resend deadline")
}

package handlers

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // G501: the part ETag is MD5 by the S3 contract.
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/blob/engine"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/gate/placement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chunkObjectSize is a viperblock chunk object: one stripe at RS(2,1).
const chunkObjectSize = 4<<20 + 10

// flakyPutBlob is a cluster with the node of one shard position stopped and
// the node of a second position failing a set number of Puts, then taking them.
// That is a live node with a short fault while its peer is down.
type flakyPutBlob struct {
	*fakeBlob

	down, flaky uint32

	// midBody makes a failing Put read half the body first, as a stream that
	// drops part way does; otherwise it fails before any byte, as a dial does.
	midBody bool
	// full makes the flaky position refuse every Put for capacity.
	full bool
	// afterFaults applies to the flaky position's Puts once its failures are
	// spent: lose the reply after the shard prepared, or stall until the request ends.
	afterFaults string
	stalled     chan struct{}

	mu       sync.Mutex
	failPuts int
	puts     map[uint32]int
	sentTo   map[uint32][]sentPut
	commits  map[uint32][]sentCommit
}

// sentPut is where one Put went and at which epoch.
type sentPut struct {
	node  config.NodeID
	key   [32]byte
	epoch uint64
}

// sentCommit is where one Commit went and what it named.
type sentCommit struct {
	node config.NodeID
	req  blob.CommitRequest
}

func newFlakyPutBlob(inner *fakeBlob, down, flaky uint32, failPuts int) *flakyPutBlob {
	return &flakyPutBlob{fakeBlob: inner, down: down, flaky: flaky, failPuts: failPuts, puts: map[uint32]int{},
		sentTo: map[uint32][]sentPut{}, commits: map[uint32][]sentCommit{}, stalled: make(chan struct{})}
}

func (b *flakyPutBlob) Put(ctx context.Context, node config.NodeID, req blob.PutRequest, body io.Reader) (*blob.PutResponse, error) {
	b.mu.Lock()
	b.puts[req.Index]++
	b.sentTo[req.Index] = append(b.sentTo[req.Index], sentPut{node: node, key: req.Key, epoch: req.Epoch})
	fail := req.Index == b.flaky && b.failPuts > 0
	if fail {
		b.failPuts--
	}
	after := ""
	if req.Index == b.flaky && !fail {
		after = b.afterFaults
	}
	b.mu.Unlock()

	switch {
	case req.Index == b.down:
		return nil, fmt.Errorf("dial node %d: peer did not answer its last dial", node)
	case req.Index == b.flaky && b.full:
		_, _ = io.Copy(io.Discard, io.LimitReader(body, req.Size))

		return nil, fmt.Errorf("put to node %d: %w", node, engine.ErrStoreFull)
	case fail && b.midBody:
		_, _ = io.CopyN(io.Discard, body, req.Size/2)

		return nil, fmt.Errorf("stream body to node %d: connection closed: Application error 0x0 (local)", node)
	case fail:
		return nil, fmt.Errorf("dial node %d: dial connection: connection refused", node)
	case after == "stall":
		close(b.stalled)
		<-ctx.Done()

		return nil, fmt.Errorf("stream body to node %d: %w", node, ctx.Err())
	case after == "full":
		_, _ = io.Copy(io.Discard, io.LimitReader(body, req.Size))

		return nil, fmt.Errorf("put to node %d: %w", node, engine.ErrStoreFull)
	case after == "lose-reply":
		if _, err := b.fakeBlob.Put(ctx, node, req, body); err != nil {
			return nil, err
		}

		return nil, fmt.Errorf("put to node %d: %w", node, blob.ErrCommitUnknown)
	}

	return b.fakeBlob.Put(ctx, node, req, body)
}

func (b *flakyPutBlob) Commit(ctx context.Context, node config.NodeID, req blob.CommitRequest) (bool, error) {
	b.mu.Lock()
	b.commits[req.Index] = append(b.commits[req.Index], sentCommit{node: node, req: req})
	b.mu.Unlock()

	return b.fakeBlob.Commit(ctx, node, req)
}

// assertSentTo checks that every Put and Commit of a position went to its
// placement node, under the record's key and epoch.
func (b *flakyPutBlob) assertSentTo(t *testing.T, index uint32, objectHash [32]byte, place ObjectToShardNodes) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	want := place.AllNodes()[index]
	require.NotEmpty(t, b.sentTo[index])
	for _, sent := range b.sentTo[index] {
		assert.Equal(t, sentPut{node: want, key: objectHash, epoch: place.WriteEpoch}, sent)
	}
	assert.Equal(t, []sentCommit{{node: want, req: blob.CommitRequest{Key: objectHash, Index: index, Epoch: place.WriteEpoch}}},
		b.commits[index])
}

func (b *flakyPutBlob) putsOn(index uint32) int {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.puts[index]
}

var _ BlobClient = (*flakyPutBlob)(nil)

// retryFixture is RS(2,1) with degraded writes on, as a three-node cluster
// runs, and a backoff that counts its rounds and does not wait.
func retryFixture() (writeFixture, *atomic.Int64) {
	f := newWriteFixture(2, 1)
	f.cfg.DegradedWrites = true
	rounds := &atomic.Int64{}
	f.cfg.shardRetryBackoff = func(int) time.Duration {
		rounds.Add(1)

		return 0
	}

	return f, rounds
}

// writeVia writes and commits an object through bc, as PutObject does.
func (f writeFixture) writeVia(ctx context.Context, bc BlobClient, key string, body []byte) (ObjectToShardNodes, writeResult, error) {
	objectHash := model.ObjectHash("b", key)
	place, err := placeShards(ctx, f.ring, f.cfg, objectHash, int64(len(body)))
	if err != nil {
		return place, writeResult{}, err
	}
	written, err := writeObject(ctx, bc, f.cfg, f.ring, bytes.NewReader(body), int64(len(body)), objectHash, place)
	if err != nil {
		return place, written, err
	}
	_, err = commitShards(ctx, bc, objectHash, place, &written, f.cfg.MinShards())

	return place, written, err
}

func TestWriteRidesOutATransientShardFailureWithOneNodeDown(t *testing.T) {
	t.Parallel()

	for _, midBody := range []bool{true, false} {
		for _, fails := range []int{1, 2, 3} {
			t.Run(fmt.Sprintf("mid-body-%t/fails-%d", midBody, fails), func(t *testing.T) {
				t.Parallel()
				f, _ := retryFixture()
				bc := newFlakyPutBlob(f.bc, 0, 1, fails)
				bc.midBody = midBody
				want := randomBytes(t, chunkObjectSize)

				ctx := context.Background()
				place, written, err := f.writeVia(ctx, bc, "k", want)
				require.NoError(t, err, "one node down and a short fault on a second must not refuse the write")
				assert.Equal(t, 2, written.landedCount())
				assert.Equal(t, fails+1, bc.putsOn(1), "the flaky shard is sent until it lands, and no more")
				bc.assertSentTo(t, 1, model.ObjectHash("b", "k"), place)

				f.bc.mu.Lock()
				shard, held := f.bc.shards[shardID{key: model.ObjectHash("b", "k"), index: 1}]
				f.bc.mu.Unlock()
				require.True(t, held, "the retried shard must be published")
				assert.Equal(t, place.WriteEpoch, shard.epoch)

				got, _, err := readObject(ctx, f.bc, f.cfg, "b", "k", place, place.Size, 0)
				require.NoError(t, err)
				assert.Equal(t, want, got)
			})
		}
	}
}

func TestWriteFailsWhenTheShardRetriesAreSpent(t *testing.T) {
	t.Parallel()

	f, rounds := retryFixture()
	bc := newFlakyPutBlob(f.bc, 0, 1, 4)
	bc.midBody = true

	_, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.ErrorIs(t, err, errShardWriteFloor)
	assert.Contains(t, err.Error(), "after 3 retries")
	assert.Equal(t, 1, strings.Count(err.Error(), "connection closed"),
		"the client error names the first pass only; the retry errors go to the log")
	assert.Equal(t, 1, written.landedCount())
	assert.Equal(t, 4, bc.putsOn(1), "the bound holds")
	assert.Equal(t, int64(3), rounds.Load())
	assert.Zero(t, f.bc.commitCalls.Load(), "a write below the floor commits nothing")
}

func TestAWriteRetryWaitEndsWithTheRequest(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.cfg.shardRetryBackoff = func(int) time.Duration {
		cancel()

		return time.Hour
	}
	bc := newFlakyPutBlob(f.bc, 0, 1, 1)

	_, _, err := f.writeVia(ctx, bc, "k", randomBytes(t, chunkObjectSize))

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, bc.putsOn(1), "no retry is sent after the request ends")
}

func TestAStalledWriteRetryEndsWithTheRequest(t *testing.T) {
	t.Parallel()

	// One failure stalls the first retry; three stall the last, after which
	// no backoff is left to see the request end.
	for _, fails := range []int{1, 3} {
		t.Run(fmt.Sprintf("fails-%d", fails), func(t *testing.T) {
			t.Parallel()
			f, _ := retryFixture()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			bc := newFlakyPutBlob(f.bc, 0, 1, fails)
			bc.afterFaults = "stall"
			go func() {
				<-bc.stalled
				cancel()
			}()

			_, _, err := f.writeVia(ctx, bc, "k", randomBytes(t, chunkObjectSize))

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, fails+1, bc.putsOn(1), "the stalled retry is the last one sent")
		})
	}
}

func TestACapacityRefusalOnARetryEndsTheRetries(t *testing.T) {
	t.Parallel()

	f, rounds := retryFixture()
	bc := newFlakyPutBlob(f.bc, 0, 1, 1)
	bc.afterFaults = "full"

	_, _, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.ErrorIs(t, err, errShardWriteFloor)
	assert.Equal(t, 2, bc.putsOn(1), "a full node is not sent the shard again")
	assert.Equal(t, int64(1), rounds.Load())
	assert.Contains(t, err.Error(), "after 1 retries")
	assert.NotErrorIs(t, err, engine.ErrStoreFull, "the first pass alone classifies the failure")
}

// handoffPutBlob is a four-node cluster where one owner refuses every Put and
// the handoff node drops its first stream, then takes the shard.
type handoffPutBlob struct {
	*fakeBlob

	owner, spare config.NodeID

	mu         sync.Mutex
	spareFails int
	puts       map[config.NodeID]int
	commitTo   map[uint32]config.NodeID
}

func (b *handoffPutBlob) Put(ctx context.Context, node config.NodeID, req blob.PutRequest, body io.Reader) (*blob.PutResponse, error) {
	b.mu.Lock()
	b.puts[node]++
	fail := node == b.spare && b.spareFails > 0
	if fail {
		b.spareFails--
	}
	b.mu.Unlock()

	switch {
	case node == b.owner:
		return nil, fmt.Errorf("dial node %d: peer did not answer its last dial", node)
	case fail:
		_, _ = io.CopyN(io.Discard, body, req.Size/2)

		return nil, fmt.Errorf("stream body to node %d: connection closed", node)
	}

	return b.fakeBlob.Put(ctx, node, req, body)
}

func (b *handoffPutBlob) Commit(ctx context.Context, node config.NodeID, req blob.CommitRequest) (bool, error) {
	b.mu.Lock()
	b.commitTo[req.Index] = node
	b.mu.Unlock()

	return b.fakeBlob.Commit(ctx, node, req)
}

var _ BlobClient = (*handoffPutBlob)(nil)

func TestAFailedHandoffIsRetriedOnTheHandoffNode(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	f.cfg.DegradedWrites = false
	f.cfg.HintedHandoff = true
	f.ring = placement.NewRing([]config.NodeID{1, 2, 3, 4})
	objectHash := model.ObjectHash("b", "k")
	spare := handoffNode(f.ring, f.cfg, objectHash)
	require.NotZero(t, spare)
	nodes, err := f.ring.Nodes(objectHash, 3)
	require.NoError(t, err)
	bc := &handoffPutBlob{fakeBlob: f.bc, owner: nodes[0], spare: spare, spareFails: 1,
		puts: map[config.NodeID]int{}, commitTo: map[uint32]config.NodeID{}}
	want := randomBytes(t, chunkObjectSize)

	place, written, err := f.writeVia(context.Background(), bc, "k", want)

	require.NoError(t, err, "the full-width floor is met once the handoff node takes the shard")
	assert.Equal(t, 1, bc.puts[nodes[0]], "the retry goes to the handoff node, not the refusing owner")
	assert.Equal(t, 2, bc.puts[spare])
	assert.Equal(t, []int{0}, written.handoff)
	assert.Equal(t, spare, written.holders[0])
	assert.Equal(t, spare, bc.commitTo[0])

	got, _, err := readObject(context.Background(), f.bc, f.cfg, "b", "k", place, place.Size, spare)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestAWriteRetryThatLosesItsReplyIsNotSentAgain(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	bc := newFlakyPutBlob(f.bc, 0, 1, 1)
	bc.afterFaults = "lose-reply"
	objectHash := model.ObjectHash("b", "k")

	place, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.ErrorIs(t, err, errShardWriteFloor, "a shard nobody confirmed does not count to the floor")
	assert.Equal(t, 2, bc.putsOn(1), "an ambiguous retry is settled, not sent again")
	assert.Contains(t, written.ambiguous, 1)
	assert.Equal(t, place.AllNodes()[1], written.holders[1])

	// The handler aborts a refused write, and the abort has to reach the
	// shard the lost reply left prepared.
	abortShards(context.Background(), bc, objectHash, place, written)
	f.bc.mu.Lock()
	defer f.bc.mu.Unlock()
	_, prepared := f.bc.prepared[shardID{key: objectHash, index: 1}]
	assert.False(t, prepared)
	assert.Empty(t, f.bc.shards)
}

func TestNoWriteRetryWhenTheFloorIsMet(t *testing.T) {
	t.Parallel()

	f, rounds := retryFixture()
	bc := newFlakyPutBlob(f.bc, 0, 1, 0)

	_, written, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.NoError(t, err)
	assert.Equal(t, 2, written.landedCount())
	assert.Equal(t, 1, bc.putsOn(0), "a write at its floor does not retry the stopped node")
	assert.Zero(t, rounds.Load())
}

func TestNoWriteRetryForAMultiStripeObject(t *testing.T) {
	t.Parallel()

	f, rounds := retryFixture()
	bc := newFlakyPutBlob(f.bc, 0, 1, 1)
	bc.midBody = true
	body := randomBytes(t, 2*streamBlockSize+2)
	require.Greater(t, writeLayout(2, int64(len(body))).shardSize, int64(streamBlockSize))

	_, _, err := f.writeVia(context.Background(), bc, "k", body)

	require.ErrorIs(t, err, errShardWriteFloor, "the body is not held, so the shard cannot be sent again")
	assert.Equal(t, 1, bc.putsOn(1))
	assert.Zero(t, rounds.Load())
}

func TestNoWriteRetryForACapacityFailure(t *testing.T) {
	t.Parallel()

	f, rounds := retryFixture()
	bc := newFlakyPutBlob(f.bc, 0, 1, 0)
	bc.full = true

	_, _, err := f.writeVia(context.Background(), bc, "k", randomBytes(t, chunkObjectSize))

	require.ErrorIs(t, err, errShardWriteFloor)
	require.ErrorIs(t, err, engine.ErrStoreFull)
	assert.Equal(t, http.StatusInternalServerError, mapPutErr(err).StatusCode, "a mixed failure answers as today")
	assert.Equal(t, 1, bc.putsOn(1), "a full node is not transient")
	assert.Zero(t, rounds.Load())
}

func TestPutObjectRidesOutATransientShardFailureWithOneNodeDown(t *testing.T) {
	t.Parallel()

	f, _ := retryFixture()
	bc := newFlakyPutBlob(f.bc, 0, 1, 2)
	bc.midBody = true
	w := httptest.NewRecorder()

	PutObject(f.mc, bc, f.ring, testCache(), f.cfg).
		ServeHTTP(w, objectPut("k", randomBytes(t, chunkObjectSize)))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, "1", w.Header().Get(degradedWriteHeader))
	assert.Equal(t, 3, bc.putsOn(1))
}

func TestUploadPartRidesOutATransientShardFailureWithOneNodeDown(t *testing.T) {
	t.Parallel()

	t.Run("one stripe", func(t *testing.T) {
		t.Parallel()
		f, _ := retryFixture()
		bc := newFlakyPutBlob(f.bc, 0, 1, 2)
		bc.midBody = true
		want := randomBytes(t, chunkObjectSize)

		ctx := context.Background()
		meta, _, err := storePart(ctx, f.mc, bc, f.ring, f.cfg, "b", "k", "upload-1", 1,
			bytes.NewReader(want), int64(len(want)), nil)
		require.NoError(t, err)
		sum := md5.Sum(want) //nolint:gosec // G401: the part ETag is MD5 by the S3 contract.
		assert.Contains(t, meta.ETag, hex.EncodeToString(sum[:]))
		assert.Equal(t, 3, bc.putsOn(1))

		record, err := metaGet(ctx, f.mc, model.TableObjects, partShardKey("upload-1", 1))
		require.NoError(t, err)
		place, err := DecodePlacement(record)
		require.NoError(t, err)
		got, _, err := readObject(ctx, f.bc, f.cfg, "b", partObjectKey("k", "upload-1", 1), place, place.Size, 0)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("two stripes", func(t *testing.T) {
		t.Parallel()
		f, _ := retryFixture()
		bc := newFlakyPutBlob(f.bc, 0, 1, 1)
		bc.midBody = true
		body := randomBytes(t, 2*streamBlockSize+2)

		_, _, err := storePart(context.Background(), f.mc, bc, f.ring, f.cfg, "b", "k", "upload-1", 1,
			bytes.NewReader(body), int64(len(body)), nil)
		require.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), errShardWriteFloor.Error()), err.Error())
		assert.Equal(t, 1, bc.putsOn(1))
	})
}

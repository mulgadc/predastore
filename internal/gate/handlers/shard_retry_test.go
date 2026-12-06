package handlers

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// flakyBlob is a cluster with one node stopped and a second node that fails a
// set number of shard opens or streams and then serves normally. That is the
// shape of a live node with a short fault while its peer is down: at RS(2,1)
// the stripe has no parity left to stand in for it.
type flakyBlob struct {
	*fakeBlob

	down  config.NodeID
	flaky config.NodeID

	mu sync.Mutex
	// failOpens is how many more opens on the flaky node fail.
	failOpens int
	// dieAfter, when positive, makes the next stream from the flaky node fail
	// after that many bytes, once.
	dieAfter int64
	// dieEvery, when positive, makes every stream from the flaky node fail
	// after that many bytes.
	dieEvery int64
	opens    map[config.NodeID]int
}

func newFlakyBlob(inner *fakeBlob, down, flaky config.NodeID, failOpens int) *flakyBlob {
	return &flakyBlob{fakeBlob: inner, down: down, flaky: flaky, failOpens: failOpens,
		opens: map[config.NodeID]int{}}
}

func (b *flakyBlob) Get(ctx context.Context, node config.NodeID, req blob.GetRequest) (io.ReadCloser, error) {
	b.mu.Lock()
	b.opens[node]++
	if node == b.down {
		b.mu.Unlock()

		return nil, fmt.Errorf("node %d is stopped", node)
	}
	if node == b.flaky && b.failOpens > 0 {
		b.failOpens--
		b.mu.Unlock()

		return nil, fmt.Errorf("node %d failed this open", node)
	}
	dieAfter := int64(0)
	if node == b.flaky && b.dieAfter > 0 {
		dieAfter, b.dieAfter = b.dieAfter, 0
	}
	if node == b.flaky && b.dieEvery > 0 {
		dieAfter = b.dieEvery
	}
	b.mu.Unlock()

	rc, err := b.fakeBlob.Get(ctx, node, req)
	if err != nil || dieAfter == 0 {
		return rc, err
	}

	return &dyingReader{ReadCloser: rc, left: dieAfter}, nil
}

func (b *flakyBlob) openCount(node config.NodeID) int {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.opens[node]
}

var _ BlobClient = (*flakyBlob)(nil)

// writeForFlakyRead writes an object at RS(2,1) and returns the node holding
// data shard 0 (stopped in the test) and the one holding data shard 1 (flaky).
func writeForFlakyRead(t *testing.T, f writeFixture, size int) (ObjectToShardNodes, []byte, config.NodeID, config.NodeID) {
	t.Helper()
	want := randomBytes(t, size)
	objectHash := model.ObjectHash(testBucket, "k")
	place, _, err := f.write(context.Background(), objectHash, bytes.NewReader(want), int64(size))
	require.NoError(t, err)
	f.publish(t, objectHash, place)

	return place, want, place.DataShardNodes[0], place.DataShardNodes[1]
}

// One node stopped and a short fault on a second node's shard: the read waits
// out the fault and returns the exact bytes. Up to three retries are allowed.
func TestReadRidesOutATransientShardErrorWithOneNodeDown(t *testing.T) {
	t.Parallel()

	for _, fails := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("fails-%d", fails), func(t *testing.T) {
			t.Parallel()
			f := newWriteFixture(2, 1)
			place, want, down, flaky := writeForFlakyRead(t, f, 1<<20)
			bc := newFlakyBlob(f.bc, down, flaky, fails)

			got, _, err := readObject(context.Background(), bc, f.cfg, testBucket, "k", place, place.Size, 0)
			require.NoError(t, err, "a transient fault on a live node must not fail the read")
			assert.Equal(t, want, got)
			assert.Equal(t, fails+1, bc.openCount(flaky),
				"the flaky shard is opened once and then once for each failure")
		})
	}
}

// A fault that outlasts the retries fails the read with an error that says the
// stripe was short after retrying, rather than returning short or wrong bytes.
func TestReadFailsWhenTheRetriesAreSpent(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	place, _, down, flaky := writeForFlakyRead(t, f, 1<<20)
	bc := newFlakyBlob(f.bc, down, flaky, 100)

	_, _, err := readObject(context.Background(), bc, f.cfg, testBucket, "k", place, place.Size, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "after 3 retries")
	assert.Equal(t, 4, bc.openCount(flaky), "one open and three retries, then no more")
}

// A shard stream that dies part way through a large object, while another node
// is stopped, is reopened at the offset the read reached and the object still
// reads exactly.
func TestADyingShardIsReopenedAtTheStripeWithOneNodeDown(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	place, want, down, flaky := writeForFlakyRead(t, f, 5*streamBlockSize)
	bc := newFlakyBlob(f.bc, down, flaky, 0)
	bc.dieAfter = 2 * streamBlockSize
	watched := &openWatcher{BlobClient: bc}

	got, _, err := readObject(context.Background(), watched, f.cfg, testBucket, "k", place, place.Size, 0)
	require.NoError(t, err)
	assert.Equal(t, want, got)

	var reopenedAt []int64
	watched.mu.Lock()
	for _, req := range watched.seen {
		if req.Index == 1 {
			reopenedAt = append(reopenedAt, req.RangeStart)
		}
	}
	watched.mu.Unlock()
	assert.Equal(t, []int64{-1, 2 * streamBlockSize}, reopenedAt,
		"the shard is opened whole and then reopened at the stripe that failed")
}

// Through the S3 surface the guest's volume uses: a chunk-sized GET, whole and
// as a range long enough to take the stripe path, answers with the exact bytes.
func TestGetObjectRidesOutATransientShardErrorWithOneNodeDown(t *testing.T) {
	t.Parallel()

	const chunk = 4_194_314 // a viperblock chunk: a 10-byte header and 1,024 4 KiB blocks
	for _, rng := range []string{"", "bytes=0-4194313", "bytes=10-4194313"} {
		t.Run("range="+rng, func(t *testing.T) {
			t.Parallel()
			f := newWriteFixture(2, 1)
			_, want, down, flaky := writeForFlakyRead(t, f, chunk)
			bc := newFlakyBlob(f.bc, down, flaky, 1)

			req := objectRequest(http.MethodGet, "k", "")
			wantStatus, wantBody := http.StatusOK, want
			if rng != "" {
				req.Header.Set("Range", rng)
				var start, end int64
				_, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
				require.NoError(t, err)
				wantStatus, wantBody = http.StatusPartialContent, want[start:end+1]
			}
			w := httptest.NewRecorder()
			GetObject(f.mc, bc, f.ring, testCache(), f.cfg).ServeHTTP(w, req)

			require.Equal(t, wantStatus, w.Code, w.Body.String())
			assert.True(t, bytes.Equal(wantBody, w.Body.Bytes()), "the body must be the exact bytes")
		})
	}
}

// Through the S3 surface, a fault that outlasts the retries is a 500 before any
// body is sent, so the client sees a failed GET and not a short object.
func TestGetObjectFailsWhenTheRetriesAreSpent(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	_, _, down, flaky := writeForFlakyRead(t, f, 1<<20)
	bc := newFlakyBlob(f.bc, down, flaky, 100)

	w := httptest.NewRecorder()
	GetObject(f.mc, bc, f.ring, testCache(), f.cfg).ServeHTTP(w, objectRequest(http.MethodGet, "k", ""))

	require.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Contains(t, w.Body.String(), "<Code>InternalError</Code>")
	assert.Contains(t, w.Body.String(), "1 of 2 shards after 3 retries")
	assert.NotContains(t, w.Body.String(), "node", "node ids belong in the gate log, not the S3 response")
}

// Each wait between rounds is on the reader's clock with the default jittered
// backoff: the read does not finish until the clock moves past every one, and
// a shard that recovers on the third reopen is read after the third wait.
func TestShardRetryWaitsOnTheReadersClock(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	f.cfg.shardRetryBackoff = nil
	place, want, down, flaky := writeForFlakyRead(t, f, 1<<20)
	bc := newFlakyBlob(f.bc, down, flaky, 3)

	clk := newTestClock()
	clk.timers = make(chan time.Duration, 16)
	type result struct {
		got []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		got, _, err := readObject(context.Background(), bc, f.cfg, testBucket, "k", place, place.Size, 0, withClock(clk))
		done <- result{got, err}
	}()

	for round := range shardRetries {
		var d time.Duration
		for d = range clk.timers {
			if d != hedgeDelay {
				break
			}
		}
		base := shardRetryBase << round
		assert.GreaterOrEqual(t, d, base*8/10, "round %d", round)
		assert.Less(t, d, base*12/10, "round %d", round)
		select {
		case res := <-done:
			t.Fatalf("the read finished before the wait of round %d: %v", round, res.err)
		default:
		}
		clk.Advance(d)
	}
	res := <-done
	require.NoError(t, res.err)
	assert.Equal(t, want, res.got)
	assert.Equal(t, 4, bc.openCount(flaky))
}

// A request that ends while the reader waits between rounds ends the read with
// its context error, and nothing is reopened after it.
func TestShardRetryWaitEndsWithTheRequest(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	f.cfg.shardRetryBackoff = nil
	place, _, down, flaky := writeForFlakyRead(t, f, 1<<20)
	bc := newFlakyBlob(f.bc, down, flaky, 1)

	clk := newTestClock()
	clk.timers = make(chan time.Duration, 16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := readObject(ctx, bc, f.cfg, testBucket, "k", place, place.Size, 0, withClock(clk))
		done <- err
	}()

	<-clk.timers
	cancel()
	err := <-done
	require.Error(t, err)
	assert.Contains(t, err.Error(), context.Canceled.Error())
	assert.Equal(t, 1, bc.openCount(flaky), "no reopen after the request ended")
}

// Multipart completion reads its parts with retries off: its wait would grow
// with the upload, so a short stripe there fails at once.
func TestNoRetryWhenTheReaderTurnsItOff(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	place, _, down, flaky := writeForFlakyRead(t, f, 1<<20)
	bc := newFlakyBlob(f.bc, down, flaky, 1)

	_, _, err := readObject(context.Background(), bc, f.cfg, testBucket, "k", place, place.Size, 0, withoutShardRetry())
	require.Error(t, err)
	assert.Equal(t, 1, bc.openCount(flaky))
}

// A server-side copy reads its source with retries off: one failed open on the
// live node fails the copy, where a GET of the same object rides it out.
func TestCopySourceReadDoesNotRetry(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	f.cfg.shardRetryBackoff = func(int) time.Duration { return 0 }
	place, _, down, flaky := writeForFlakyRead(t, f, 1<<20)
	bc := newFlakyBlob(f.bc, down, flaky, 1)

	ctx := context.Background()
	stream, err := openCopyStream(ctx, bc, f.cfg, model.ObjectHash(testBucket, "k"),
		place, 0, place.Size, 0, place.Size)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, stream)
	stream.close(ctx)
	require.Error(t, err)
	assert.Equal(t, 1, bc.openCount(flaky), "the copy must not reopen the lost shard")
}

// The retry budget is per read, not per stripe. A shard stream that drops once
// in each stripe of a five-stripe object uses the three retries on stripes 1
// to 3, and the read then fails at stripe 4 without a fourth reopen.
func TestShardRetryBudgetIsSharedAcrossStripes(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	f.cfg.shardRetryBackoff = func(int) time.Duration { return 0 }
	place, _, down, flaky := writeForFlakyRead(t, f, 10*streamBlockSize)
	bc := newFlakyBlob(f.bc, down, flaky, 0)
	bc.dieEvery = streamBlockSize

	_, _, err := readObject(context.Background(), bc, f.cfg, testBucket, "k", place, place.Size, 0)
	require.Error(t, err)
	assert.Equal(t, 4, bc.openCount(flaky), "one open and three retries for the whole read")
}

// The schedule is about 100, 200 and 400 ms, each scaled by 0.8 to 1.2.
func TestShardRetryDelayIsBoundedAndJittered(t *testing.T) {
	t.Parallel()

	for round, base := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond} {
		lo, hi := base*8/10, base*12/10
		assert.Equal(t, lo, shardRetryDelay(round, 0))
		assert.Less(t, shardRetryDelay(round, 0.999999), hi)
		for range 100 {
			d := jitteredShardRetryDelay(round)
			assert.GreaterOrEqual(t, d, lo)
			assert.Less(t, d, hi)
		}
	}
}

// While parity covers the loss nothing is retried: the stopped node is asked
// once and the backoff is never consulted.
func TestNoRetryWhileParityCoversTheLoss(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	var asked atomic.Int64
	f.cfg.shardRetryBackoff = func(int) time.Duration { asked.Add(1); return 0 }
	place, want, down, flaky := writeForFlakyRead(t, f, 3*streamBlockSize)
	bc := newFlakyBlob(f.bc, down, flaky, 0)

	got, _, err := readObject(context.Background(), bc, f.cfg, testBucket, "k", place, place.Size, 0)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, 1, bc.openCount(down))
	assert.Zero(t, asked.Load(), "a loss parity covers must not wait for a retry")
}

// A record written before striping has a block equal to its shard, so a retry
// could reread a whole shard. It is never retried, whatever the shard size.
func TestNoRetryForARecordWrittenBeforeStriping(t *testing.T) {
	t.Parallel()

	for _, size := range []int{1 << 20, 10 << 20} {
		t.Run(fmt.Sprintf("%d-bytes", size), func(t *testing.T) {
			t.Parallel()
			f := newWriteFixture(2, 1)
			place, _, down, flaky := writeForFlakyRead(t, f, size)
			place.BlockSize = 0
			bc := newFlakyBlob(f.bc, down, flaky, 1)

			_, _, err := readObject(context.Background(), bc, f.cfg, testBucket, "k", place, place.Size, 0)
			require.Error(t, err)
			assert.Equal(t, 1, bc.openCount(flaky), "a record written before striping is not reopened")
		})
	}
}

// A reopened shard whose body never arrives, on the last round, does not hold
// the read past the request: cancelling it ends the read with the context
// error, not with spent retries, and closes the stream.
func TestAStalledRetryEndsWithTheRequest(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	place, _, down, flaky := writeForFlakyRead(t, f, 1<<20)
	stall := &stallReopenBlob{flakyBlob: newFlakyBlob(f.bc, down, flaky, 3),
		reading: make(chan struct{}), closed: make(chan struct{})}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := readObject(ctx, stall, f.cfg, testBucket, "k", place, place.Size, 0)
		done <- err
	}()

	<-stall.reading
	cancel()
	err := <-done
	require.Error(t, err)
	assert.Contains(t, err.Error(), context.Canceled.Error())
	assert.NotContains(t, err.Error(), "retries")
	assert.Equal(t, 4, stall.openCount(flaky), "the stall is on the third reopen")
	<-stall.closed
}

// stallReopenBlob serves the flaky node's reopen as a stream that delivers
// nothing until it is closed.
type stallReopenBlob struct {
	*flakyBlob

	reading chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (b *stallReopenBlob) Get(ctx context.Context, node config.NodeID, req blob.GetRequest) (io.ReadCloser, error) {
	rc, err := b.flakyBlob.Get(ctx, node, req)
	if err != nil || node != b.flaky {
		return rc, err
	}
	_ = rc.Close()

	return &stalledReader{blob: b}, nil
}

type stalledReader struct {
	blob *stallReopenBlob
}

func (r *stalledReader) Read([]byte) (int, error) {
	r.blob.once.Do(func() { close(r.blob.reading) })
	<-r.blob.closed

	return 0, io.ErrClosedPipe
}

func (r *stalledReader) Close() error {
	select {
	case <-r.blob.closed:
	default:
		close(r.blob.closed)
	}

	return nil
}

var _ BlobClient = (*stallReopenBlob)(nil)

// Through the S3 surface, a stripe that stays short after the header has gone
// ends the body short of Content-Length, and an HTTP client sees that as a
// failed read rather than a complete object.
func TestGetObjectTruncatesWhenRetriesAreSpentAfterTheHeader(t *testing.T) {
	t.Parallel()

	f := newWriteFixture(2, 1)
	_, want, down, flaky := writeForFlakyRead(t, f, 5*streamBlockSize)
	bc := newFlakyBlob(f.bc, down, flaky, 0)
	bc.dieAfter = streamBlockSize
	gone := &noReopenBlob{BlobClient: bc, node: flaky}

	get := GetObject(f.mc, gone, f.ring, testCache(), f.cfg)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		get.ServeHTTP(w, r.WithContext(WithObject(r.Context(), model.Object{
			Bucket: model.Bucket{Name: testBucket}, Key: "k",
		})))
	}))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL + "/" + testBucket + "/k")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, int64(len(want)), resp.ContentLength)

	got, err := io.ReadAll(resp.Body)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF, "the client must see the body end early")
	assert.Less(t, len(got), len(want))
	assert.Equal(t, int64(shardRetries), gone.refused.Load(), "every round reopened the lost shard")
}

// nodeDownBlob is a cluster with one node stopped for writes and reads alike.
type nodeDownBlob struct {
	*fakeBlob

	down config.NodeID
}

func (b *nodeDownBlob) Put(ctx context.Context, node config.NodeID, req blob.PutRequest, body io.Reader) (*blob.PutResponse, error) {
	if node == b.down {
		return nil, fmt.Errorf("node %d is stopped", node)
	}

	return b.fakeBlob.Put(ctx, node, req, body)
}

func (b *nodeDownBlob) Commit(ctx context.Context, node config.NodeID, req blob.CommitRequest) (bool, error) {
	if node == b.down {
		return false, fmt.Errorf("node %d is stopped", node)
	}

	return b.fakeBlob.Commit(ctx, node, req)
}

func (b *nodeDownBlob) Get(ctx context.Context, node config.NodeID, req blob.GetRequest) (io.ReadCloser, error) {
	if node == b.down {
		return nil, fmt.Errorf("node %d is stopped", node)
	}

	return b.fakeBlob.Get(ctx, node, req)
}

var _ BlobClient = (*nodeDownBlob)(nil)

// With the shipped defaults (degraded_writes and hinted_handoff absent), one
// node of three stopped does not refuse writes, and every object written then
// reads back exactly, with many requests in flight at once.
func TestOneNodeDownWritesAndReadsManyObjectsConcurrently(t *testing.T) {
	t.Parallel()

	const objects = 32
	f := newWriteFixture(2, 1)
	f.cfg.DegradedWrites = config.RS{}.DegradedWritesEnabled()
	f.cfg.HintedHandoff = config.RS{}.HintedHandoffEnabled()
	bc := &nodeDownBlob{fakeBlob: f.bc, down: 2}
	put := PutObject(f.mc, bc, f.ring, testCache(), f.cfg)
	get := GetObject(f.mc, bc, f.ring, testCache(), f.cfg)

	bodies := make([][]byte, objects)
	for i := range bodies {
		bodies[i] = randomBytes(t, 64<<10+i*4099)
	}

	var wg sync.WaitGroup
	codes := make([]int, objects)
	for i := range objects {
		wg.Go(func() {
			w := httptest.NewRecorder()
			put.ServeHTTP(w, objectPut(fmt.Sprintf("k%d", i), bodies[i]))
			codes[i] = w.Code
		})
	}
	wg.Wait()
	for i, code := range codes {
		require.Equal(t, http.StatusOK, code, "PUT k%d with one node down", i)
	}

	got := make([][]byte, objects)
	for i := range objects {
		wg.Go(func() {
			w := httptest.NewRecorder()
			get.ServeHTTP(w, objectRequest(http.MethodGet, fmt.Sprintf("k%d", i), ""))
			codes[i], got[i] = w.Code, w.Body.Bytes()
		})
	}
	wg.Wait()
	for i := range objects {
		require.Equal(t, http.StatusOK, codes[i], "GET k%d with one node down", i)
		assert.True(t, bytes.Equal(bodies[i], got[i]), "k%d must read back exactly", i)
	}
}

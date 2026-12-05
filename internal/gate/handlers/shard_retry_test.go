package handlers

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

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
	assert.Contains(t, w.Body.String(), "after 3 retries")
}

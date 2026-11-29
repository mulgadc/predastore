// A short range across a block is served by one direct read of each piece.
// With StreamRangeReads the pieces are read at once rather than one after
// the other; the response is still written only when every piece is in.

package handlers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// viperblockChunk is an encrypted viperblock chunk: a 10-byte header and 1,024
// sealed blocks of 4,112 bytes. Under RS(2,1) each data shard holds one half.
const viperblockChunk = 10 + 1024*4112

// pieceHoldBlob holds one exact shard request until another one starts, or until
// a timeout. It records whether the other request started while it was held,
// which is what tells concurrent piece reads from sequential ones.
type pieceHoldBlob struct {
	*fakeBlob

	hold, wait func(blob.GetRequest) bool
	started    chan struct{}
	timeout    time.Duration
	overlapped atomic.Bool
	fired      atomic.Bool
}

func (b *pieceHoldBlob) Get(ctx context.Context, node config.NodeID, req blob.GetRequest) (io.ReadCloser, error) {
	if b.wait(req) && b.fired.CompareAndSwap(false, true) {
		close(b.started)
	}
	if b.hold(req) {
		select {
		case <-b.started:
			b.overlapped.Store(true)
		case <-time.After(b.timeout):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.fakeBlob.Get(ctx, node, req)
}

var _ BlobClient = (*pieceHoldBlob)(nil)

// boundaryPieces returns the two direct requests a range across the shard
// boundary of a two-shard single-block object makes.
func boundaryPieces(size, start, end int64) (first, second blob.GetRequest) {
	half := (size + 1) / 2
	first = blob.GetRequest{Index: 0, RangeStart: start, RangeEnd: half - 1}
	second = blob.GetRequest{Index: 1, RangeStart: 0, RangeEnd: end - half}
	return first, second
}

func sameRange(a, b blob.GetRequest) bool {
	return a.Index == b.Index && a.RangeStart == b.RangeStart && a.RangeEnd == b.RangeEnd
}

func TestConcurrentPiecesOverlapTheirShardReads(t *testing.T) {
	t.Parallel()

	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%v", stream), func(t *testing.T) {
			t.Parallel()
			f := newWriteFixture(2, 1)
			f.cfg.StreamRangeReads = stream
			body := publishedObject(t, f, viperblockChunk)

			half := int64((viperblockChunk + 1) / 2)
			start, end := half-1<<19, half+1<<19-1
			first, second := boundaryPieces(viperblockChunk, start, end)
			bc := &pieceHoldBlob{
				fakeBlob: f.bc,
				hold:     func(r blob.GetRequest) bool { return sameRange(r, first) },
				wait:     func(r blob.GetRequest) bool { return sameRange(r, second) },
				started:  make(chan struct{}),
				timeout:  time.Second,
			}

			req := objectRequest(http.MethodGet, "k", "")
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			w := httptest.NewRecorder()
			GetObject(f.mc, bc, f.ring, testCache(), f.cfg).ServeHTTP(w, req)

			require.Equal(t, http.StatusPartialContent, w.Code)
			require.Equal(t, body[start:end+1], w.Body.Bytes())
			assert.Equal(t, stream, bc.overlapped.Load(),
				"the second piece's read started while the first was held: %v", bc.overlapped.Load())
		})
	}
}

// pieceFailBlob fails every request a predicate names.
type pieceFailBlob struct {
	*fakeBlob

	fail func(blob.GetRequest) bool
}

func (b *pieceFailBlob) Get(ctx context.Context, node config.NodeID, req blob.GetRequest) (io.ReadCloser, error) {
	if b.fail(req) {
		return nil, errors.New("shard read refused")
	}
	return b.fakeBlob.Get(ctx, node, req)
}

var _ BlobClient = (*pieceFailBlob)(nil)

// headerCounter counts status writes, so a response written twice shows.
type headerCounter struct {
	*httptest.ResponseRecorder

	headers int
}

func (h *headerCounter) WriteHeader(code int) {
	h.headers++
	h.ResponseRecorder.WriteHeader(code)
}

func TestConcurrentPiecesFallBackBeforeAnyByte(t *testing.T) {
	t.Parallel()

	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%v", stream), func(t *testing.T) {
			t.Parallel()
			f := newWriteFixture(2, 1)
			f.cfg.StreamRangeReads = stream
			body := publishedObject(t, f, viperblockChunk)

			half := int64((viperblockChunk + 1) / 2)
			start, end := half-4096, half+4095
			_, second := boundaryPieces(viperblockChunk, start, end)
			// The owner's direct read and the parity a range rebuild needs both
			// fail; the stripe reader opens whole data shards and succeeds.
			bc := &pieceFailBlob{fakeBlob: f.bc, fail: func(r blob.GetRequest) bool {
				return sameRange(r, second) || (r.Index == 2 && r.RangeEnd >= 0)
			}}

			req := objectRequest(http.MethodGet, "k", "")
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			w := &headerCounter{ResponseRecorder: httptest.NewRecorder()}
			GetObject(f.mc, bc, f.ring, testCache(), f.cfg).ServeHTTP(w, req)

			require.Equal(t, http.StatusPartialContent, w.Code)
			assert.Equal(t, 1, w.headers, "one status for the response")
			assert.Equal(t, body[start:end+1], w.Body.Bytes())
		})
	}
}

// The short last stripe is where a range of a few bytes spans three pieces.
// It keeps the sequential path, and returns the same bytes either way.
func TestConcurrentPiecesAtTheShortLastStripe(t *testing.T) {
	t.Parallel()

	const size = 2*streamBlockSize + 2 // shard size streamBlockSize + 1
	f := newWriteFixture(2, 1)
	body := publishedObject(t, f, size)
	lay := newLayout(2, size, streamBlockSize)
	start, end := int64(2*streamBlockSize-1), int64(2*streamBlockSize+1)
	require.Len(t, lay.pieces(start, end), 3)

	for _, stream := range []bool{false, true} {
		cfg := f.cfg
		cfg.StreamRangeReads = stream
		req := objectRequest(http.MethodGet, "k", "")
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		w := httptest.NewRecorder()
		GetObject(f.mc, f.bc, f.ring, testCache(), cfg).ServeHTTP(w, req)

		require.Equal(t, http.StatusPartialContent, w.Code, "stream=%v", stream)
		assert.Equal(t, body[start:end+1], w.Body.Bytes(), "stream=%v", stream)
	}
}

// Every range shape, with the toggle off and on, returns the object's bytes.
func TestRangedReadsAgreeWithTheToggleOnAndOff(t *testing.T) {
	t.Parallel()

	for _, size := range []int64{viperblockChunk, 10 + 1024*4096, 3*streamBlockSize + 7919} {
		f := newWriteFixture(2, 1)
		body := publishedObject(t, f, size)
		half := (size + 1) / 2
		ranges := [][2]int64{
			{0, 4095}, {half - 5, half + 4}, {half - 1<<20, half + 1<<20 - 1},
			{streamBlockSize - 1, streamBlockSize}, {size - 1, size - 1}, {0, size - 1},
		}
		for _, stream := range []bool{false, true} {
			cfg := f.cfg
			cfg.StreamRangeReads = stream
			for _, r := range ranges {
				if r[1] >= size || r[0] < 0 {
					continue
				}
				req := objectRequest(http.MethodGet, "k", "")
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", r[0], r[1]))
				w := httptest.NewRecorder()
				GetObject(f.mc, f.bc, f.ring, testCache(), cfg).ServeHTTP(w, req)

				require.Equal(t, http.StatusPartialContent, w.Code, "size %d range %v stream=%v", size, r, stream)
				require.Equal(t, body[r[0]:r[1]+1], w.Body.Bytes(), "size %d range %v stream=%v", size, r, stream)
			}
		}
	}
}

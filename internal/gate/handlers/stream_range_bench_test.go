package handlers

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
)

// shardDelayBlob delays every shard read by a fixed time before it answers, as a
// shard on another host does.
type shardDelayBlob struct {
	*fakeBlob

	delay time.Duration
}

func (b *shardDelayBlob) Get(ctx context.Context, node config.NodeID, req blob.GetRequest) (io.ReadCloser, error) {
	if b.delay > 0 {
		select {
		case <-time.After(b.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.fakeBlob.Get(ctx, node, req)
}

var _ BlobClient = (*shardDelayBlob)(nil)

// BenchmarkGetObjectRangeStream measures a 1 MiB range across the shard
// boundary of an encrypted viperblock chunk, and one inside a shard, with each
// shard read delayed as on another host, with StreamRangeReads off and on.
// The off arm runs the base code path.
func BenchmarkGetObjectRangeStream(b *testing.B) {
	f := newWriteFixture(2, 1)
	publishedObject(b, f, viperblockChunk)
	half := int64((viperblockChunk + 1) / 2)
	cases := []struct {
		name       string
		start, end int64
	}{
		{name: "crossing/1MiB", start: half - 1<<19, end: half + 1<<19 - 1},
		{name: "crossing/2MiB", start: half - 1<<20, end: half + 1<<20 - 1},
		{name: "inside/1MiB", start: 10, end: 10 + 1<<20 - 1},
	}
	// Concurrent readers of a 4 KiB range across the shard boundary, the
	// existing parallel case, with the toggle off and on.
	for _, stream := range []bool{false, true} {
		cfg := f.cfg
		cfg.StreamRangeReads = stream
		handler := GetObject(f.mc, f.bc, f.ring, testCache(), cfg)
		start, end := half-2048, half+2047
		b.Run(fmt.Sprintf("crossing/4KiB/parallel/stream=%v", stream), func(b *testing.B) {
			b.SetBytes(end - start + 1)
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					req := objectRequest(http.MethodGet, "k", "")
					req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, req)
					if w.Code != http.StatusPartialContent || int64(w.Body.Len()) != end-start+1 {
						b.Errorf("range %d-%d: status %d, %d bytes", start, end, w.Code, w.Body.Len())
					}
				}
			})
		})
	}
	for _, delay := range []time.Duration{0, 500 * time.Microsecond, 2 * time.Millisecond} {
		bc := &shardDelayBlob{fakeBlob: f.bc, delay: delay}
		for _, c := range cases {
			for _, stream := range []bool{false, true} {
				cfg := f.cfg
				cfg.StreamRangeReads = stream
				handler := GetObject(f.mc, bc, f.ring, testCache(), cfg)
				b.Run(fmt.Sprintf("%s/delay=%s/stream=%v", c.name, delay, stream), func(b *testing.B) {
					b.SetBytes(c.end - c.start + 1)
					b.ReportAllocs()
					for range b.N {
						req := objectRequest(http.MethodGet, "k", "")
						req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", c.start, c.end))
						w := httptest.NewRecorder()
						handler.ServeHTTP(w, req)
						if w.Code != http.StatusPartialContent || int64(w.Body.Len()) != c.end-c.start+1 {
							b.Fatalf("range %d-%d: status %d, %d bytes", c.start, c.end, w.Code, w.Body.Len())
						}
					}
				})
			}
		}
	}
}

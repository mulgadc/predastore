package handlers

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/gate/placement"
)

// quietLogs discards logging for one benchmark. The blob stores log as they
// open, and a line landing between a benchmark's name and its result is a
// result benchstat cannot parse.
func quietLogs(b *testing.B) {
	b.Helper()
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(prev) })
}

// benchSizes span a small object, the common viperblock chunk, and the largest
// the in-process fixtures carry.
var benchSizes = []struct {
	name string
	size int
}{
	{"4KiB", 4 << 10},
	{"64KiB", 64 << 10},
	{"1MiB", 1 << 20},
	{"4MiB", 4 << 20},
	{"32MiB", 32 << 20},
}

// BenchmarkPutObjectRealStore is the whole PutObject handler over real blob
// stores: the stream to every holder, the commits and the floor they are held
// to, then the placement swap. Each iteration writes a fresh key, as viperblock
// does with a chunk, so no write overwrites another.
func BenchmarkPutObjectRealStore(b *testing.B) {
	for _, p := range rsProfiles {
		for _, sz := range benchSizes {
			b.Run(p.String()+"/"+sz.name, func(b *testing.B) {
				quietLogs(b)
				g := newRealStoreGate(b, p)
				body := bytes.Repeat([]byte("x"), sz.size)
				b.SetBytes(int64(sz.size))
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if rr := g.put(fmt.Sprintf("k%09d", i), body); rr.Code != http.StatusOK {
						b.Fatalf("put: %d %s", rr.Code, rr.Body.String())
					}
				}
			})
		}
	}
}

// BenchmarkPutObjectRealStoreDegraded is the same write with one shard lost
// after sending, so every iteration runs at the floor rather than full width.
func BenchmarkPutObjectRealStoreDegraded(b *testing.B) {
	for _, p := range rsProfiles {
		for _, sz := range benchSizes[2:4] {
			b.Run(p.String()+"/"+sz.name, func(b *testing.B) {
				quietLogs(b)
				g := newRealStoreGate(b, p)
				g.bc.arm(shardFaults{failPut: []uint32{1}})
				body := bytes.Repeat([]byte("x"), sz.size)
				b.SetBytes(int64(sz.size))
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if rr := g.put(fmt.Sprintf("k%09d", i), body); rr.Code != http.StatusOK {
						b.Fatalf("put: %d %s", rr.Code, rr.Body.String())
					}
				}
			})
		}
	}
}

// BenchmarkPutObjectRealStoreClosedConnection is an RS(2,1) write whose first
// Put of one shard fails on a closed connection, at the common chunk size and
// the largest one-stripe object.
func BenchmarkPutObjectRealStoreClosedConnection(b *testing.B) {
	for _, sz := range []struct {
		name string
		size int
	}{{"4MiB", 4 << 20}, {"8MiB", 8 << 20}} {
		b.Run("rs-2-1/"+sz.name, func(b *testing.B) {
			quietLogs(b)
			g := newRealStoreGate(b, rsProfiles[0])
			g.bc.arm(shardFaults{closeOnce: []uint32{1}})
			body := bytes.Repeat([]byte("x"), sz.size)
			b.SetBytes(int64(sz.size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if rr := g.put(fmt.Sprintf("k%09d", i), body); rr.Code != http.StatusOK {
					b.Fatalf("put: %d %s", rr.Code, rr.Body.String())
				}
			}
		})
	}
}

// BenchmarkPutObjectClosedConnectionBurst is a batch of concurrent RS(2,1)
// chunk writes whose shard 1 all go to one holder when the gate evicts its
// connection to it: each resends on the one replacement connection.
func BenchmarkPutObjectClosedConnectionBurst(b *testing.B) {
	const batch = 8
	quietLogs(b)
	g := newRealStoreGate(b, rsProfiles[0])
	keys := keysWithHolder(b, g.ring, 1, config.NodeID(1), batch*b.N)
	g.bc.evict = func(node config.NodeID) {
		if c, err := g.pool.Dial(context.Background(), node); err == nil {
			g.pool.Evict(c)
		}
	}
	g.bc.arm(shardFaults{closeOnce: []uint32{1}})
	body := bytes.Repeat([]byte("x"), 4<<20)
	var short, failed atomic.Int64
	b.SetBytes(batch * int64(len(body)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		g.bc.newBatch()
		var wg sync.WaitGroup
		for j := range batch {
			wg.Go(func() {
				rr := g.put(keys[i*batch+j], body)
				switch {
				case rr.Code != http.StatusOK:
					failed.Add(1)
				case rr.Header().Get(degradedWriteHeader) != "":
					short.Add(1)
				}
			})
		}
		wg.Wait()
	}
	b.ReportMetric(float64(short.Load())/float64(b.N), "short/batch")
	b.ReportMetric(float64(failed.Load())/float64(b.N), "failed/batch")
}

// keysWithHolder returns n keys of bucket bkt whose shard at index is placed on holder.
func keysWithHolder(b *testing.B, ring *placement.Ring, index int, holder config.NodeID, n int) []string {
	b.Helper()
	keys := make([]string, 0, n)
	for i := 0; len(keys) < n; i++ {
		key := fmt.Sprintf("k%09d", i)
		nodes, err := ring.Nodes(model.ObjectHash("bkt", key), 3)
		if err != nil {
			b.Fatal(err)
		}
		if nodes[index] == holder {
			keys = append(keys, key)
		}
	}

	return keys
}

// BenchmarkPutObjectSilentHolder is an RS(2,1) write while one holder takes
// dials and never answers them. The first PUT waits out one dial and marks the
// holder silent; each timed PUT then fails fast to it and writes at the floor.
func BenchmarkPutObjectSilentHolder(b *testing.B) {
	for _, sz := range benchSizes[2:4] {
		b.Run("rs-2-1/"+sz.name, func(b *testing.B) {
			quietLogs(b)
			g := newFailFastGate(b, 250*time.Millisecond)
			g.start(b, 1)
			g.start(b, 2)
			body := bytes.Repeat([]byte("x"), sz.size)
			if rr := g.put("first", body); rr.Code != http.StatusOK {
				b.Fatalf("first put: %d %s", rr.Code, rr.Body.String())
			}
			b.SetBytes(int64(sz.size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if rr := g.put(fmt.Sprintf("k%09d", i), body); rr.Code != http.StatusOK {
					b.Fatalf("put: %d %s", rr.Code, rr.Body.String())
				}
			}
		})
	}
}

// BenchmarkPutObjectSilentHolderParallel is the silent-holder write from many
// callers at once, each failing fast to the same silent node.
func BenchmarkPutObjectSilentHolderParallel(b *testing.B) {
	for _, sz := range []int{64 << 10, 1 << 20} {
		b.Run(fmt.Sprintf("rs-2-1/%dKiB", sz>>10), func(b *testing.B) {
			quietLogs(b)
			g := newFailFastGate(b, 250*time.Millisecond)
			g.start(b, 1)
			g.start(b, 2)
			body := bytes.Repeat([]byte("x"), sz)
			if rr := g.put("first", body); rr.Code != http.StatusOK {
				b.Fatalf("first put: %d %s", rr.Code, rr.Body.String())
			}
			var seq atomic.Uint64
			b.SetBytes(int64(sz))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if rr := g.put(fmt.Sprintf("k%09d", seq.Add(1)), body); rr.Code != http.StatusOK {
						b.Errorf("put: %d %s", rr.Code, rr.Body.String())
						return
					}
				}
			})
		})
	}
}

// BenchmarkCopyObjectRealStore copies one source to a fresh destination each
// iteration: the read of every source shard, then the write and its floor.
func BenchmarkCopyObjectRealStore(b *testing.B) {
	for _, p := range rsProfiles {
		for _, sz := range benchSizes[2:4] {
			b.Run(p.String()+"/"+sz.name, func(b *testing.B) {
				quietLogs(b)
				g := newRealStoreGate(b, p)
				if rr := g.put("src", bytes.Repeat([]byte("s"), sz.size)); rr.Code != http.StatusOK {
					b.Fatalf("seed: %d %s", rr.Code, rr.Body.String())
				}
				b.SetBytes(int64(sz.size))
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if rr := g.copy("src", fmt.Sprintf("d%09d", i)); !succeeded(rr) {
						b.Fatalf("copy: %d %s", rr.Code, rr.Body.String())
					}
				}
			})
		}
	}
}

// BenchmarkUploadPartRealStore uploads a fresh part number each iteration,
// which is the path whose commit moved ahead of its parts row.
func BenchmarkUploadPartRealStore(b *testing.B) {
	for _, p := range rsProfiles {
		for _, sz := range benchSizes[2:4] {
			b.Run(p.String()+"/"+sz.name, func(b *testing.B) {
				quietLogs(b)
				g := newRealStoreGate(b, p)
				upload := g.createUpload(b, "mp")
				body := bytes.Repeat([]byte("p"), sz.size)
				b.SetBytes(int64(sz.size))
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if rr := g.uploadPart("mp", upload, i%10000+1, body); !succeeded(rr) {
						b.Fatalf("upload part: %d %s", rr.Code, rr.Body.String())
					}
				}
			})
		}
	}
}

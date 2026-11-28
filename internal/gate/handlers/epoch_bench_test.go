package handlers

import (
	"context"
	"sync/atomic"
	"testing"
)

var benchEpochSink uint64

// BenchmarkEpochMinterNext is the minter with a ceiling that reserves once a
// window, and the same minter forced to reserve for every epoch, from one
// caller and from GOMAXPROCS callers that contend for its lock.
func BenchmarkEpochMinterNext(b *testing.B) {
	for _, forced := range []bool{false, true} {
		name := "cached"
		if forced {
			name = "forced"
		}
		newMinter := func(b *testing.B) *EpochMinter {
			opts := memOptions(newMemFS())
			opts.ReserveEveryCall = forced
			m, err := NewEpochMinterWith(1, newCeilingMeta(), opts)
			if err != nil {
				b.Fatal(err)
			}
			return m
		}
		b.Run(name, func(b *testing.B) {
			m := newMinter(b)
			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				e, err := m.Next(ctx)
				if err != nil {
					b.Fatal(err)
				}
				benchEpochSink = e
			}
		})
		b.Run(name+"-parallel", func(b *testing.B) {
			m := newMinter(b)
			ctx := context.Background()
			var sink atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					e, err := m.Next(ctx)
					if err != nil {
						b.Error(err)
						return
					}
					sink.Store(e)
				}
			})
			benchEpochSink = sink.Load()
		})
	}
}

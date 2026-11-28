package handlers

import (
	"context"
	"testing"
)

var benchEpochSink uint64

// BenchmarkEpochMinterNext is the minter with a ceiling that reserves once a
// window, and the same minter forced to reserve for every epoch.
func BenchmarkEpochMinterNext(b *testing.B) {
	for _, forced := range []bool{false, true} {
		name := "cached"
		if forced {
			name = "forced"
		}
		b.Run(name, func(b *testing.B) {
			opts := memOptions(newMemFS())
			opts.ReserveEveryCall = forced
			m, err := NewEpochMinterWith(1, newCeilingMeta(), opts)
			if err != nil {
				b.Fatal(err)
			}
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
	}
}

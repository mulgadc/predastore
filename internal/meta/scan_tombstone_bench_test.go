package meta

import (
	"errors"
	"fmt"
	"testing"
)

// BenchmarkScanFromPageBeforeADeletedRange reads a one-row page whose row is
// followed by n deleted keys and then one live key. A scan that stops at its
// row does the same work for every n.
func BenchmarkScanFromPageBeforeADeletedRange(b *testing.B) {
	for _, n := range []int{0, 10_000, 100_000} {
		b.Run(fmt.Sprintf("deleted=%d", n), func(b *testing.B) {
			db := newTestDB(b)
			dbSet(b, db, []byte("p/0"), []byte("live"))
			wb := db.NewWriteBatch()
			for i := range n {
				if err := wb.Set(fmt.Appendf(nil, "p/1/%07d", i), []byte("gone")); err != nil {
					b.Fatal(err)
				}
			}
			if err := wb.Flush(); err != nil {
				b.Fatal(err)
			}
			wb = db.NewWriteBatch()
			for i := range n {
				if err := wb.Delete(fmt.Appendf(nil, "p/1/%07d", i)); err != nil {
					b.Fatal(err)
				}
			}
			if err := wb.Flush(); err != nil {
				b.Fatal(err)
			}
			dbSet(b, db, []byte("p/2"), []byte("live"))
			fsm := NewFSM(db)
			for b.Loop() {
				err := fsm.ScanFrom("p/", "", func(string, []byte) error { return errPageFull })
				if !errors.Is(err, errPageFull) {
					b.Fatalf("scan: %v", err)
				}
			}
		})
	}
}

// BenchmarkScanUnlimited reads every row under a prefix of n live keys, each
// written twice, with every tenth key deleted, as an unlimited scan does.
func BenchmarkScanUnlimited(b *testing.B) {
	for _, n := range []int{1_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			db := newTestDB(b)
			for round := range 2 {
				wb := db.NewWriteBatch()
				for i := range n {
					if err := wb.Set(fmt.Appendf(nil, "p/%07d", i), fmt.Appendf(nil, "v%d", round)); err != nil {
						b.Fatal(err)
					}
				}
				if err := wb.Flush(); err != nil {
					b.Fatal(err)
				}
			}
			wb := db.NewWriteBatch()
			for i := 0; i < n; i += 10 {
				if err := wb.Delete(fmt.Appendf(nil, "p/%07d", i)); err != nil {
					b.Fatal(err)
				}
			}
			if err := wb.Flush(); err != nil {
				b.Fatal(err)
			}
			fsm := NewFSM(db)
			want := n - (n+9)/10
			for b.Loop() {
				rows := 0
				if err := fsm.Scan("p/", func(string, []byte) error { rows++; return nil }); err != nil {
					b.Fatal(err)
				}
				if rows != want {
					b.Fatalf("scan returned %d rows, want %d", rows, want)
				}
			}
		})
	}
}

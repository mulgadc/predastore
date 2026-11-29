package meta

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

var errPageFull = errors.New("page full")

type scanRow struct{ key, value string }

func scanPage(t *testing.T, fsm *FSM, prefix, after string, limit int) []scanRow {
	t.Helper()
	var rows []scanRow
	// Stop on the row that reaches the limit, as the meta server does.
	err := fsm.ScanFrom(prefix, after, func(key string, value []byte) error {
		rows = append(rows, scanRow{key, string(value)})
		if limit > 0 && len(rows) >= limit {
			return errPageFull
		}
		return nil
	})
	if !errors.Is(err, errPageFull) {
		require.NoError(t, err)
	}
	return rows
}

// A scan returns each live key once with its newest value, skips deleted keys,
// and continues after a cursor that was overwritten or deleted, whatever the
// iterator does with the older versions and tombstones underneath.
func TestScanFrom_ReturnsTheNewestLiveVersionOfEachKey(t *testing.T) {
	db := newTestDB(t)
	for v := range 3 {
		dbSet(t, db, []byte("p/a"), fmt.Appendf(nil, "a%d", v))
	}
	for _, k := range []string{"p/b1", "p/b2", "p/b3"} {
		dbSet(t, db, []byte(k), []byte("gone"))
		require.NoError(t, db.Update(func(txn *badger.Txn) error { return txn.Delete([]byte(k)) }))
	}
	dbSet(t, db, []byte("p/c"), []byte("c0"))
	dbSet(t, db, []byte("p/d"), []byte("d0"))
	require.NoError(t, db.Update(func(txn *badger.Txn) error { return txn.Delete([]byte("p/d")) }))
	dbSet(t, db, []byte("p/d"), []byte("d1"))
	dbSet(t, db, []byte("q/x"), []byte("outside"))
	fsm := NewFSM(db)

	all := []scanRow{{"p/a", "a2"}, {"p/c", "c0"}, {"p/d", "d1"}}
	require.Equal(t, all, scanPage(t, fsm, "p/", "", 0), "unlimited scan")
	require.Equal(t, all[:1], scanPage(t, fsm, "p/", "", 1), "first page")
	require.Equal(t, all[1:], scanPage(t, fsm, "p/", "p/a", 0), "after an overwritten cursor")
	require.Equal(t, all[1:2], scanPage(t, fsm, "p/", "p/b2", 1), "after a deleted cursor")
	require.Equal(t, all[2:], scanPage(t, fsm, "p/", "p/c", 0), "before a key deleted and written again")
	require.Empty(t, scanPage(t, fsm, "p/", "p/d", 0), "after the last key")
}

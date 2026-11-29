package meta

import (
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"go.etcd.io/bbolt"
)

// trimBatch is how many entries one write transaction deletes when a
// snapshot trims the log. bolt has one writer, so appends wait behind each
// transaction; a batch this size holds them for milliseconds, not seconds.
const trimBatch = 1000

var (
	_ raft.LogStore    = (*logStore)(nil)
	_ raft.StableStore = (*logStore)(nil)
)

// logStore is the raft log and stable store. It deletes a strict prefix of
// the log in short transactions so appends interleave with a snapshot's trim.
type logStore struct {
	*raftboltdb.BoltStore

	batch       uint64
	deleteRange func(from, to uint64) error
	beforeStore func()

	// storeStart is when the log write in progress began, as nanoseconds
	// after opened plus one, or 0 with none. Measured on the monotonic clock,
	// so a wall-clock step cannot hide or invent a stall. Raft writes its log
	// from one goroutine.
	opened     time.Time
	storeStart atomic.Int64
}

// openLogStore opens the raft log without syncing bolt's freelist. Synced, the
// freelist is rewritten on every commit and holds every page a snapshot's log
// truncation freed, which made each one-entry commit cost megabytes.
func openLogStore(path string) (*logStore, error) {
	bolt, err := raftboltdb.New(raftboltdb.Options{
		Path: path,
		BoltOptions: &bbolt.Options{
			NoFreelistSync: true,
			FreelistType:   bbolt.FreelistMapType,
		},
	})
	if err != nil {
		return nil, err
	}
	return &logStore{BoltStore: bolt, batch: trimBatch, deleteRange: bolt.DeleteRange, opened: time.Now()}, nil
}

// DeleteRange splits only a prefix: a range that covers the first entry and
// ends before the last, which may start below the first if another trim got
// there first. A suffix or the whole log stays one transaction.
func (s *logStore) DeleteRange(from, to uint64) error {
	first, err := s.FirstIndex()
	if err != nil {
		return err
	}
	last, err := s.LastIndex()
	if err != nil {
		return err
	}
	if from > first || to >= last {
		return s.deleteRange(from, to)
	}
	for lo := max(from, first); lo <= to; lo += s.batch {
		if err := s.deleteRange(lo, lo+min(s.batch-1, to-lo)); err != nil {
			return err
		}
	}
	return nil
}

func (s *logStore) StoreLog(log *raft.Log) error {
	return s.StoreLogs([]*raft.Log{log})
}

func (s *logStore) StoreLogs(logs []*raft.Log) error {
	s.storeStart.Store(int64(time.Since(s.opened)) + 1)
	defer s.storeStart.Store(0)
	if s.beforeStore != nil {
		s.beforeStore()
	}
	return s.BoltStore.StoreLogs(logs)
}

// storeOpenFor reports whether a log write is in progress and how long it has
// run. now must carry a monotonic reading, as time.Now does.
func (s *logStore) storeOpenFor(now time.Time) (time.Duration, bool) {
	start := s.storeStart.Load()
	if start == 0 {
		return 0, false
	}
	return now.Sub(s.opened) - time.Duration(start-1), true
}

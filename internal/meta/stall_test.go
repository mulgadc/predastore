package meta

import (
	"testing"
	"time"
)

// A rejoin barrier that commits just before a second log write stalls must
// not let clients back in while raft traffic is stopped for that stall.
func TestCheckStall_BarrierCommitDoesNotUndoRenewedFence(t *testing.T) {
	opened := time.Now()
	s := &Server{bolt: &logStore{opened: opened}, layer: &RPCStreamLayer{}}
	s.withdrawn.Store(true)
	s.rejoinReady.Store(true)
	s.bolt.storeStart.Store(1)

	s.checkStall(opened.Add(stallBound + time.Second))

	if !s.layer.withdrawn.Load() {
		t.Fatal("raft traffic resumed while a log write is held past the bound")
	}
	if !s.withdrawn.Load() {
		t.Fatal("clients were let back in while a log write is held past the bound")
	}
	if s.rejoinReady.Load() {
		t.Fatal("a barrier commit from before the stall is still pending; it would let clients in once the write returns")
	}
}

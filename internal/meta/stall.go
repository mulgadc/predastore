package meta

import (
	"context"
	"log/slog"
	"time"

	"github.com/hashicorp/raft"
)

const (
	// stallBound is how long a leader's raft log write may run before the
	// replica withdraws. A healthy write takes milliseconds; a stalled drive
	// holds one for its 10 s I/O timeout.
	stallBound = 2 * time.Second
	stallPoll  = 250 * time.Millisecond
	// rejoinBarrierWait bounds how long the barrier a replica that kept
	// leadership commits before it serves again waits to be queued.
	rejoinBarrierWait = time.Second
)

// watchStall withdraws a leader whose log write has not returned. Raft
// heartbeats without touching the disk, so a leader blocked on its log keeps
// its followers from electing while it commits nothing.
func (s *Server) watchStall(ctx context.Context) {
	ticker := time.NewTicker(stallPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkStall(time.Now())
		}
	}
}

func (s *Server) checkStall(now time.Time) {
	open, writing := s.bolt.storeOpenFor(now)
	stalled := writing && open > stallBound
	if !s.withdrawn.Load() {
		if stalled && s.raft.State() == raft.Leader {
			s.withdrawn.Store(true)
			s.layer.withdrawn.Store(true)
			slog.Warn("Meta leader's raft log write has not returned; withdrawing so the other replicas elect a leader",
				"replica", s.cfg.NodeID, "open_ms", open.Milliseconds())
		}
		return
	}

	// Withdrawn. A held write, the rejoin barrier's included, keeps raft
	// traffic stopped. Once none is held, traffic resumes so the replica can
	// learn of a successor, and clients wait until raft settles who leads.
	if stalled {
		s.layer.withdrawn.Store(true)
		return
	}
	if writing {
		return
	}
	s.layer.withdrawn.Store(false)
	if s.raft.State() != raft.Leader {
		s.rejoin(false)
		return
	}
	if s.rejoining.CompareAndSwap(false, true) {
		// The barrier writes to the log, so it runs off the watchdog: a
		// second stall must still be seen.
		s.stallWork.Go(func() {
			defer s.rejoining.Store(false)
			if err := s.raft.Barrier(rejoinBarrierWait).Error(); err == nil {
				s.rejoin(true)
			}
		})
	}
}

// rejoin lets clients back in, unless raft traffic was stopped again for a
// new stall meanwhile.
func (s *Server) rejoin(barrier bool) {
	if s.layer.withdrawn.Load() {
		return
	}
	if s.withdrawn.CompareAndSwap(true, false) {
		slog.Info("Meta replica serves again after its raft log write returned",
			"replica", s.cfg.NodeID, "leader", s.raft.State() == raft.Leader, "barrier", barrier)
	}
}

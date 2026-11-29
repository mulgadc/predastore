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
	// rejoinBarrierWait bounds the barrier a replica that kept leadership
	// commits before it serves again.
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
	open := s.bolt.storeOpenFor(now)
	if !s.withdrawn.Load() {
		if open > stallBound && s.raft.State() == raft.Leader {
			s.withdrawn.Store(true)
			s.layer.withdrawn.Store(true)
			slog.Warn("Meta leader's raft log write has not returned; withdrawing so the other replicas elect a leader",
				"replica", s.cfg.NodeID, "open_ms", open.Milliseconds())
		}
		return
	}
	if open > 0 {
		return
	}

	// Raft traffic resumes first, so the replica can learn of a successor.
	// Clients wait until raft settles who leads.
	s.layer.withdrawn.Store(false)
	if s.raft.State() == raft.Leader {
		if err := s.raft.Barrier(rejoinBarrierWait).Error(); err != nil {
			return
		}
	}
	s.withdrawn.Store(false)
	slog.Info("Meta replica serves again after its raft log write returned",
		"replica", s.cfg.NodeID, "leader", s.raft.State() == raft.Leader)
}

package meta

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stallableLogs holds one replica's raft log writes until released, the way a
// drive that has stopped completing I/O holds them.
type stallableLogs struct {
	stalled atomic.Uint64 // the stalled replica's id, 0 for none
	release chan struct{}
	once    sync.Once
}

func (s *stallableLogs) option(id config.NodeID, cfg *Config) {
	cfg.beforeStore = func() {
		if s.stalled.Load() == uint64(id) {
			<-s.release
		}
	}
}

func (s *stallableLogs) unstall() { s.once.Do(func() { close(s.release) }) }

// A leader whose log write never returns still heartbeats, so without a
// withdrawal the followers never elect and no write commits anywhere.
func TestLeaderStall_WritesCommitThroughNewLeader(t *testing.T) {
	logs := &stallableLogs{release: make(chan struct{})}
	cluster := startMapHeadTestCluster(t, logs.option)
	t.Cleanup(logs.unstall)
	all := cluster.client(cluster.voters...)
	ctx := t.Context()

	stalled := cluster.leader(t, all)
	require.NoError(t, all.Put(ctx, "before", []byte("v0")))

	logs.stalled.Store(uint64(stalled))
	start := time.Now()
	writeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	require.NoError(t, all.Put(writeCtx, "during", []byte("v1")),
		"a write must commit through the healthy replicas while the leader's log is held")
	t.Logf("write committed %s after the leader's log stalled", time.Since(start))

	var leader config.NodeID
	for _, id := range cluster.voters {
		status, err := all.Status(ctx, id)
		if err == nil && status.IsLeader && id != stalled {
			leader = id
		}
	}
	assert.NotZero(t, leader, "a healthy replica leads while the old leader is stalled")

	logs.unstall()
	require.Eventually(t, func() bool {
		status, err := all.Status(ctx, stalled)
		return err == nil && !status.IsLeader
	}, 5*time.Second, 20*time.Millisecond, "the old leader steps down once its log write returns")

	value, err := all.LeaderGet(ctx, "during")
	require.NoError(t, err)
	assert.Equal(t, []byte("v1"), value)
}

// productionTimers leaves raft's timers at the replica's defaults.
func productionTimers(_ config.NodeID, cfg *Config) {
	cfg.HeartbeatTimeout, cfg.ElectionTimeout, cfg.LeaderLeaseTimeout, cfg.CommitTimeout = 0, 0, 0, 0
}

// waitWithdrawn waits until the stalled replica refuses a write at once with
// no leader hint, which it does only once it has withdrawn.
func waitWithdrawn(t *testing.T, c *Client, stalled config.NodeID) {
	t.Helper()
	require.Eventually(t, func() bool {
		resp, err := c.SendWrite(t.Context(), stalled, OpMetaPut, "probe", []byte("p"))
		return err == nil && resp.Err == ErrCodeNotLeader && resp.Leader == ""
	}, 10*time.Second, 50*time.Millisecond, "the stalled leader withdraws")
}

// With production timers, a follower keeps naming the stalled leader until its
// heartbeat timeout, and the election takes longer than the gate's attempts
// last unless refusals are waited out.
func TestLeaderStall_ProductionTimersStaleLeaderHint(t *testing.T) {
	logs := &stallableLogs{release: make(chan struct{})}
	cluster := startMapHeadTestCluster(t, logs.option, productionTimers)
	t.Cleanup(logs.unstall)
	all := cluster.client(cluster.voters...)
	ctx := t.Context()

	stalled := cluster.leader(t, all)
	require.NoError(t, all.Put(ctx, "before", []byte("v0")))
	logs.stalled.Store(uint64(stalled))
	waitWithdrawn(t, all, stalled)

	fresh := cluster.client(cluster.voters...)
	fresh.cacheLeader(stalled)
	writeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	require.NoError(t, fresh.Put(writeCtx, "during", []byte("v1")),
		"a write sent to the withdrawn leader commits once the healthy replicas elect")
}

// A stall that ends before any successor is elected leaves the replica the
// leader; it serves again once a barrier commits through the quorum.
func TestLeaderStall_ReleaseWithoutSuccessor(t *testing.T) {
	logs := &stallableLogs{release: make(chan struct{})}
	cluster := startMapHeadTestCluster(t, logs.option)
	t.Cleanup(logs.unstall)
	all := cluster.client(cluster.voters...)
	ctx := t.Context()

	stalled := cluster.leader(t, all)
	require.NoError(t, all.Put(ctx, "before", []byte("v0")))
	// One follower stopped leaves the other unable to win an election alone.
	for _, id := range cluster.voters {
		if id != stalled {
			cluster.stops[id]()
			break
		}
	}
	logs.stalled.Store(uint64(stalled))
	waitWithdrawn(t, all, stalled)

	logs.unstall()
	writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	require.NoError(t, all.Put(writeCtx, "after", []byte("v1")),
		"the replica serves again once its log write returns and a barrier commits")
	value, err := all.LeaderGet(ctx, "after")
	require.NoError(t, err)
	assert.Equal(t, []byte("v1"), value)
}

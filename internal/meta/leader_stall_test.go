package meta

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stallableLogs holds one replica's raft log writes, the way a drive that has
// stopped completing I/O holds them, until a write is let through or the
// stall ends.
type stallableLogs struct {
	stalled atomic.Uint64 // the stalled replica's id, 0 for none
	pass    chan struct{}
	done    chan struct{}
	once    sync.Once
}

func newStallableLogs() *stallableLogs {
	return &stallableLogs{pass: make(chan struct{}, 1), done: make(chan struct{})}
}

func (s *stallableLogs) option(id config.NodeID, cfg *Config) {
	cfg.beforeStore = func() {
		if s.stalled.Load() == uint64(id) {
			select {
			case <-s.pass:
			case <-s.done:
			}
		}
	}
}

// passOne lets the held write return and holds the next one.
func (s *stallableLogs) passOne() { s.pass <- struct{}{} }

func (s *stallableLogs) unstall() {
	s.once.Do(func() {
		s.stalled.Store(0)
		close(s.done)
	})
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

// A leader whose log write never returns still heartbeats, so without a
// withdrawal the followers never elect and no write commits anywhere.
func TestLeaderStall_WritesCommitThroughNewLeader(t *testing.T) {
	logs := newStallableLogs()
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
	require.NotZero(t, leader, "a healthy replica leads while the old leader is stalled")

	// Once its log write returns, the old leader learns of the successor and
	// serves again as a follower: it refuses and names the new leader. Until
	// then it must never accept a write.
	logs.unstall()
	require.Eventually(t, func() bool {
		resp, err := all.SendWrite(ctx, stalled, OpMetaPut, "rejoin-probe", []byte("p"))
		if err != nil {
			return false
		}
		require.NotEmpty(t, resp.Err, "the old leader accepted a write after a successor was elected")
		return resp.Err == ErrCodeNotLeader && resp.Leader == RaftAddress(leader)
	}, 5*time.Second, 20*time.Millisecond, "the old leader rejoins as a follower that names the new leader")

	value, err := all.LeaderGet(ctx, "during")
	require.NoError(t, err)
	assert.Equal(t, []byte("v1"), value)
}

// productionTimers leaves raft's timers at the replica's defaults.
func productionTimers(_ config.NodeID, cfg *Config) {
	cfg.HeartbeatTimeout, cfg.ElectionTimeout, cfg.LeaderLeaseTimeout, cfg.CommitTimeout = 0, 0, 0, 0
}

// With production timers, a follower keeps naming the stalled leader until its
// heartbeat timeout, and the election takes longer than the gate's attempts
// last unless refusals are waited out.
func TestLeaderStall_ProductionTimersStaleLeaderHint(t *testing.T) {
	// The watchdog keeps its production values too. Registered first, the
	// restore runs after every replica has stopped.
	shortBound, shortPoll := stallBound, stallPoll
	stallBound, stallPoll = prodStallBound, prodStallPoll
	t.Cleanup(func() { stallBound, stallPoll = shortBound, shortPoll })
	logs := newStallableLogs()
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

// A stall that ends with no successor elected leaves the replica leading, in
// its term or, after its lease lapses, a later one. It serves again only once
// raft has settled that, and a stall of its next write keeps it withdrawn.
func TestLeaderStall_ReleaseWithoutSuccessor(t *testing.T) {
	logs := newStallableLogs()
	cluster := startMapHeadTestCluster(t, logs.option)
	t.Cleanup(logs.unstall)
	all := cluster.client(cluster.voters...)
	ctx := t.Context()

	stalled := cluster.leader(t, all)
	require.NoError(t, all.Put(ctx, "before", []byte("v0")))
	// One follower stopped leaves the other unable to win an election alone.
	var follower config.NodeID
	for _, id := range cluster.voters {
		if id == stalled {
			continue
		}
		if follower == 0 {
			cluster.stops[id]()
		}
		follower = id
	}
	logs.stalled.Store(uint64(stalled))
	waitWithdrawn(t, all, stalled)

	// A placement retirement is refused the same way, before its preflight.
	retire := request(string(append([]byte("objects/"), bytes.Repeat([]byte{0x01}, 32)...)), 0)
	retire.Epoch = 2
	resp, err := all.call(ctx, stalled, OpMetaRetirePlacement, retire, []byte("observed"))
	require.NoError(t, err)
	assert.Equal(t, ErrCodeNotLeader, resp.Err)
	assert.Empty(t, resp.Leader)

	// The held write returns; the rejoin barrier's write is held next. The
	// replica must stay withdrawn past the stall bound.
	logs.passOne()
	require.Never(t, func() bool {
		resp, err := all.SendWrite(ctx, stalled, OpMetaPut, "early", []byte("p"))
		return err == nil && resp.Err == ""
	}, stallBound+time.Second, 100*time.Millisecond, "the replica served before its barrier committed")

	logs.unstall()
	require.Eventually(t, func() bool {
		resp, err := all.SendWrite(ctx, stalled, OpMetaPut, "after", []byte("v1"))
		return err == nil && resp.Err == ""
	}, 10*time.Second, 50*time.Millisecond, "the replica serves again once its barrier commits")
	after, err := all.Status(ctx, stalled)
	require.NoError(t, err)
	assert.True(t, after.IsLeader, "no successor was elected")
	other, err := all.Status(ctx, follower)
	require.NoError(t, err)
	assert.False(t, other.IsLeader)
}

package meta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/hashicorp/raft"
	"github.com/mulgadc/predastore/internal/rpc"
	"github.com/mulgadc/predastore/internal/telemetry"
	"github.com/mulgadc/predastore/internal/transport"
)

const (
	// leaderPoll is how often the leader watch samples raft while it waits.
	leaderPoll = 100 * time.Millisecond

	// raftShutdownWait bounds the graceful raft shutdown: without quorum the
	// future never resolves, and the stores must still be released.
	raftShutdownWait = 5 * time.Second

	// applyTimeout bounds one consensus write.
	applyTimeout = 10 * time.Second
)

// Server is one meta replica: the raft node itself, its FSM and badger store,
// and the rpc handlers fronting them (see handlers.go). A process running
// several replicas builds one Server per node, each with its own rpc server
// and connection pool, so a Server never learns that it has siblings.
type Server struct {
	cfg Config

	pool      *rpc.ConnPool
	layer     *RPCStreamLayer
	transport *raft.NetworkTransport
	raft      *raft.Raft
	fsm       *FSM
	badgerDB  *badger.DB
	bolt      *logStore

	// One authority barrier can remain pending after its caller times out.
	authorityQueue          authorityReadQueue
	authorityProof          authorityProofState
	authorityAppliedBarrier atomic.Uint64

	// raftUp is set once raft exists. Callers outside Run reach the Server as
	// soon as it is built, so they need a published answer rather than a read
	// of a field Run has not written yet.
	raftUp atomic.Bool

	// withdrawn is set while this replica refuses client traffic because its
	// raft log write has not returned. See watchStall.
	withdrawn atomic.Bool
	// rejoining is set while the barrier that lets a withdrawn leader serve
	// again is pending; stallWork holds that goroutine. rejoinReady reports
	// its commit to the watchdog, which alone changes the fences.
	rejoining   atomic.Bool
	rejoinReady atomic.Bool
	stallWork   sync.WaitGroup

	// unregisterMetrics detaches the raft and storage gauge callbacks. They are
	// nil until raft exists, since both read it on every collection.
	unregisterMetrics     func() error
	unregisterMetaMetrics func() error
}

// New validates cfg and applies its defaults. It creates no directory, opens
// no database, starts no raft node and binds nothing: everything the replica
// holds is acquired by Run and released by it.
func New(cfg Config) (*Server, error) {
	if cfg.NodeID == 0 {
		return nil, errors.New("node id is required")
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("node %d has no data directory", cfg.NodeID)
	}
	if cfg.Resolver == nil {
		return nil, fmt.Errorf("node %d has no resolver", cfg.NodeID)
	}
	// A replica no peer can dial cannot replicate. Failing here says so, rather
	// than leaving a raft node campaigning alone behind an open store.
	if len(cfg.Listeners) == 0 {
		return nil, fmt.Errorf("node %d has no listeners", cfg.NodeID)
	}

	cfg.LeaderTimeout = orDefault(cfg.LeaderTimeout, 30*time.Second)
	cfg.HeartbeatTimeout = orDefault(cfg.HeartbeatTimeout, 1000*time.Millisecond)
	cfg.ElectionTimeout = orDefault(cfg.ElectionTimeout, 1000*time.Millisecond)
	cfg.CommitTimeout = orDefault(cfg.CommitTimeout, 50*time.Millisecond)
	// raft's own defaults are 8192 and 10240, which covers about 5,100 object
	// writes: any outage longer than that took a whole snapshot install.
	// Retaining a million writes instead costs about 566 MB of bolt log, and
	// bolt files never shrink, so this is a floor rather than a peak.
	cfg.SnapshotInterval = orDefault(cfg.SnapshotInterval, 120*time.Second)
	cfg.SnapshotThreshold = orDefault(cfg.SnapshotThreshold, snapshotThreshold)
	cfg.TrailingLogs = orDefault(cfg.TrailingLogs, trailingLogs)
	cfg.LeaderLeaseTimeout = orDefault(cfg.LeaderLeaseTimeout, 500*time.Millisecond)

	return &Server{cfg: cfg}, nil
}

const (
	// trailingLogs is how far back a replica can fall and still catch up by
	// replaying the log instead of taking the whole keyspace.
	trailingLogs = 2_000_000

	// snapshotThreshold is set to the same figure on purpose. A snapshot
	// writes the whole store, so taking one every T entries costs each write
	// an amortised store/T on top of itself: a threshold well under the row
	// count is write amplification. See the sizing rule in DESIGN.md.
	snapshotThreshold = 2_000_000
)

// orDefault replaces an unset value with the default for its field.
func orDefault[T comparable](v, def T) T {
	var unset T
	if v == unset {
		return def
	}
	return v
}

// Run opens the replica's stores, starts raft, answers rpc on the configured
// listeners until ctx is cancelled, and then shuts the lot down. The leader
// watch runs alongside the rpc server and stops with it.
func (s *Server) Run(ctx context.Context) error {
	srv, err := s.open()
	if err != nil {
		return errors.Join(err, s.shutdown())
	}

	watching := make(chan struct{})
	go func() {
		defer close(watching)
		s.watchLeader(ctx)
	}()
	stallWatching := make(chan struct{})
	go func() {
		defer close(stallWatching)
		s.watchStall(ctx)
	}()

	// The rpc drain waits on the raft dial handlers, and those are parked in
	// Deliver until the layer closes. Closing it here rather than in shutdown
	// is what lets the drain finish instead of waiting out the peer's deadline.
	served := make(chan struct{})
	defer close(served)
	go func() {
		select {
		case <-ctx.Done():
			s.layer.Close()
		case <-served:
		}
	}()

	serveErr := srv.Run(ctx)
	<-watching
	<-stallWatching
	// A pending rejoin barrier ends when raft shuts down.
	err = errors.Join(serveErr, s.shutdown())
	s.stallWork.Wait()
	return err
}

// open acquires everything the replica runs on, in dependency order: the rpc
// plumbing it is reached through, then its stores, then raft itself. Whatever
// it took before a failure is released by the shutdown Run runs after it.
func (s *Server) open() (*rpc.Server, error) {
	// One pool serves both directions: the client dials peers from it and the
	// rpc server donates the connections it accepts back to it, so a
	// connection carries raft traffic whichever end opened it.
	s.pool = rpc.NewConnPool(s.cfg.NodeID, s.cfg.Resolver)
	s.layer = NewRPCStreamLayer(RaftAddress(s.cfg.NodeID), raftDial(rpc.NewClient(s.pool)))

	mux := rpc.NewMux()
	rpc.RegisterHandler(mux, OpRaftDial, s.handleRaftDial)
	rpc.RegisterHandler(mux, OpMetaGet, s.handleGet)
	rpc.RegisterHandler(mux, OpMetaPut, s.handlePut)
	rpc.RegisterHandler(mux, OpMetaSwap, s.handleSwap)
	if s.cfg.serveTxn {
		rpc.RegisterHandler(mux, OpMetaTxn, s.handleTxn)
	}
	rpc.RegisterHandler(mux, OpMetaPutMax, s.handlePutMax)
	rpc.RegisterHandler(mux, OpMetaDelete, s.handleDelete)
	rpc.RegisterHandler(mux, OpMetaScan, s.handleScan)
	rpc.RegisterHandler(mux, OpMetaLastKey, s.handleLastKey)
	rpc.RegisterHandler(mux, OpMetaAuthorityGet, s.handleAuthorityGet)
	rpc.RegisterHandler(mux, OpMetaRetirePlacement, s.handleRetirePlacement)
	rpc.RegisterHandler(mux, OpMetaStatus, s.handleStatus)
	srv, err := rpc.NewServer(mux, s.cfg.Listeners, s.pool)
	if err != nil {
		return nil, err
	}

	// Creating the badger directory creates the data directory with it; the
	// bolt store and the snapshots land beside it.
	badgerDir := filepath.Join(s.cfg.DataDir, "badger")
	if err := os.MkdirAll(badgerDir, 0750); err != nil {
		return nil, fmt.Errorf("create data directory %s: %w", s.cfg.DataDir, err)
	}

	s.badgerDB, err = badger.Open(badger.DefaultOptions(badgerDir).
		WithLoggingLevel(badger.WARNING).
		WithSyncWrites(true)) // Ensure durability.
	if err != nil {
		return nil, fmt.Errorf("open badger: %w", err)
	}
	opts := []FSMOption{WithNode(s.cfg.NodeID)}
	if s.cfg.OnKeyChanged != nil {
		opts = append(opts, OnKeyChanged(s.cfg.OnKeyChanged))
	}
	if s.fsm, err = OpenFSM(s.badgerDB, opts...); err != nil {
		return nil, err
	}
	if err := s.fsm.rebuildMapHeads(); err != nil {
		return nil, fmt.Errorf("build map-head index: %w", err)
	}

	s.bolt, err = openLogStore(filepath.Join(s.cfg.DataDir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("create bolt store: %w", err)
	}
	s.bolt.beforeStore = s.cfg.beforeStore
	snapshots, err := newSnapshotStore(filepath.Join(s.cfg.DataDir, "snapshots"), 2, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("create snapshot store: %w", err)
	}

	slog.Info("setting up raft transport over rpc stream layer", "advertiseAddr", s.layer.Addr())
	s.transport = raft.NewNetworkTransport(s.layer, 3, 10*time.Second, os.Stderr)

	s.raft, err = raft.NewRaft(s.raftConfig(), s.fsm, s.bolt, s.bolt, snapshots, s.transport)
	if err != nil {
		return nil, fmt.Errorf("create raft: %w", err)
	}
	// NewRaft replays any local snapshot before it returns, so every restore
	// from here on is one a leader sent because this replica fell outside the
	// log it retains. That is the difference the FSM cannot see for itself.
	s.fsm.serving.Store(true)
	s.raftUp.Store(true)
	// Consensus state is only observable once raft exists. A failure to
	// register loses the gauges, not the replica, so it is logged and left.
	unregister, err := telemetry.RegisterRaftGauges(s.raftSnapshot)
	if err != nil {
		slog.Warn("failed to register raft metrics", "node", s.cfg.NodeID, "error", err)
	} else {
		s.unregisterMetrics = unregister
	}
	unregisterMeta, err := telemetry.RegisterMetaGauges(s.metaSnapshot)
	if err != nil {
		slog.Warn("failed to register meta storage metrics", "node", s.cfg.NodeID, "error", err)
	} else {
		s.unregisterMetaMetrics = unregisterMeta
	}

	if s.cfg.Bootstrap {
		if err := s.bootstrap(); err != nil {
			return nil, fmt.Errorf("bootstrap cluster: %w", err)
		}
	}
	return srv, nil
}

// raftSnapshot adapts this replica's status to the shape the gauges observe.
// It is called on every metric collection, so it reads local state only.
func (s *Server) raftSnapshot() telemetry.RaftSnapshot {
	st := s.status()
	return telemetry.RaftSnapshot{
		NodeID:       st.NodeID,
		State:        st.State,
		LeaderKnown:  st.Leader != "",
		Term:         st.Term,
		CommitIndex:  st.CommitIndex,
		AppliedIndex: st.AppliedIndex,
	}
}

// metaSnapshot adapts this replica's storage state to the shape the gauges
// observe. Like raftSnapshot it is called on every collection, so it reads
// raft's own stats map and badger's cached size and touches no file itself.
func (s *Server) metaSnapshot() telemetry.MetaSnapshot {
	stats := s.raft.Stats()

	snap := telemetry.MetaSnapshot{
		NodeID:        strconv.FormatUint(uint64(s.cfg.NodeID), 10),
		SnapshotIndex: parseRaftStat(stats["last_snapshot_index"]),
		LastLogIndex:  parseRaftStat(stats["last_log_index"]),
	}

	// The LSM tree and the value log are reported separately: badger
	// preallocates the value log file, so its size steps rather than grows,
	// and only the LSM tree tracks the state machine's real size on disk.
	if s.badgerDB != nil {
		lsm, vlog := s.badgerDB.Size()
		snap.FSMLSMBytes = lsm
		snap.FSMVLogBytes = vlog
	}
	return snap
}

// parseRaftStat reads one numeric field out of raft's stats map, reporting an
// absent or unparseable value as zero.
func parseRaftStat(v string) int64 {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// raftConfig applies this replica's identity and tuning over raft's own
// defaults. New guarantees every field it sets is non-zero.
func (s *Server) raftConfig() *raft.Config {
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(strconv.FormatUint(uint64(s.cfg.NodeID), 10))
	cfg.HeartbeatTimeout = s.cfg.HeartbeatTimeout
	cfg.ElectionTimeout = s.cfg.ElectionTimeout
	cfg.CommitTimeout = s.cfg.CommitTimeout
	cfg.SnapshotInterval = s.cfg.SnapshotInterval
	cfg.SnapshotThreshold = s.cfg.SnapshotThreshold
	cfg.TrailingLogs = s.cfg.TrailingLogs
	cfg.LeaderLeaseTimeout = s.cfg.LeaderLeaseTimeout
	return cfg
}

// bootstrap initializes the cluster with all configured peers. Every replica
// may attempt it: the peer set is identical across them, so the attempt is
// idempotent and a bootstrapped cluster reports ErrCantBootstrap.
func (s *Server) bootstrap() error {
	servers := make([]raft.Server, 0, len(s.cfg.Peers))
	for _, peer := range s.cfg.Peers {
		servers = append(servers, raft.Server{
			ID:      raft.ServerID(strconv.FormatUint(uint64(peer), 10)),
			Address: raft.ServerAddress(RaftAddress(peer)),
		})
	}

	future := s.raft.BootstrapCluster(raft.Configuration{Servers: servers})
	if err := future.Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
		return err
	}
	return nil
}

// raftDial opens a raft connection through this replica's own client. Raft
// advertises node keys as addresses, so dialing one is parsing out the node id
// and opening a stream to it.
func raftDial(cli *rpc.Client) RaftDialFunc {
	return func(ctx context.Context, address raft.ServerAddress) (transport.Stream, error) {
		target, err := ParseRaftAddress(string(address))
		if err != nil {
			return nil, err
		}
		return rpc.OpenStream(ctx, cli, target, OpRaftDial, &RaftDial{})
	}
}

// watchLeader fires OnLeader once a leader is observed, or once LeaderTimeout
// expires without one: whoever waits on it would otherwise wait forever on a
// cluster that never elects. A cancelled run fires nothing, having nothing
// left to release.
func (s *Server) watchLeader(ctx context.Context) {
	if s.cfg.OnLeader == nil {
		return
	}

	ticker := time.NewTicker(leaderPoll)
	defer ticker.Stop()
	timeout := time.NewTimer(s.cfg.LeaderTimeout)
	defer timeout.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if s.leaderAddr() == "" {
				continue
			}
		case <-timeout.C:
			slog.Warn("no leader elected within timeout", "timeout", s.cfg.LeaderTimeout)
		}
		s.cfg.OnLeader()
		return
	}
}

// shutdown releases what open acquired, in reverse: the network first, so a
// replica that has lost quorum fails fast rather than blocking on elections,
// then raft, then the stores it was writing to.
func (s *Server) shutdown() error {
	slog.Info("starting shutdown")
	var errs []error

	// Detached before raft goes away, so a collection landing mid-shutdown
	// cannot read a replica that is already tearing itself down.
	if s.unregisterMetrics != nil {
		if err := s.unregisterMetrics(); err != nil {
			errs = append(errs, fmt.Errorf("unregister raft metrics: %w", err))
		}
		s.unregisterMetrics = nil
	}
	if s.unregisterMetaMetrics != nil {
		if err := s.unregisterMetaMetrics(); err != nil {
			errs = append(errs, fmt.Errorf("unregister meta storage metrics: %w", err))
		}
		s.unregisterMetaMetrics = nil
	}

	// Closing the transport first stops all network activity: it prevents
	// election loops when peers have already stopped, and turns their calls
	// into immediate errors instead of timeouts.
	if s.transport != nil {
		if err := s.transport.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close transport: %w", err))
		}
	}
	if s.raft != nil {
		errs = append(errs, s.shutdownRaft())
	}
	if s.bolt != nil {
		if err := s.bolt.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close bolt store: %w", err))
		}
	}
	if s.badgerDB != nil {
		if err := s.badgerDB.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close badger: %w", err))
		}
	}
	if s.pool != nil {
		if err := s.pool.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close connection pool: %w", err))
		}
	}

	slog.Info("shutdown complete")
	return errors.Join(errs...)
}

// shutdownRaft waits out the graceful shutdown, giving up after
// raftShutdownWait so an unreachable quorum cannot hold the stores open.
func (s *Server) shutdownRaft() error {
	done := make(chan error, 1)
	future := s.raft.Shutdown()
	go func() { done <- future.Error() }()

	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("shutdown raft: %w", err)
		}
		return nil
	case <-time.After(raftShutdownWait):
		return fmt.Errorf("raft shutdown timed out after %s", raftShutdownWait)
	}
}

// put stores a key-value pair through raft consensus.
func (s *Server) put(key string, value []byte) error {
	return s.apply(Command{Type: CommandPut, Key: []byte(key), Value: value})
}

func (s *Server) putMax(key string, value []byte, epoch uint64) error {
	return s.apply(Command{Type: CommandPutMax, Key: []byte(key), Value: value, Epoch: epoch})
}

// swap stores a value and returns the one it replaced.
func (s *Server) swap(key string, value []byte) ([]byte, error) {
	return s.applyValue(Command{Type: CommandSwap, Key: []byte(key), Value: value})
}

// txn proposes a conditional transaction. A not-leader error means raft
// appended nothing; every other error leaves the outcome unknown.
func (s *Server) txn(checks []TxnCheck, writes []TxnWrite) (TxnResult, error) {
	if !s.leads() {
		return TxnResult{}, ErrNotLeader
	}
	data, err := json.Marshal(Command{Type: CommandTxn, Checks: checks, Writes: writes})
	if err != nil {
		return TxnResult{}, fmt.Errorf("marshal command: %w", err)
	}

	future := s.raft.Apply(data, applyTimeout)
	if err := future.Error(); err != nil {
		// raft answers ErrNotLeader only for an entry it never appended.
		if errors.Is(err, raft.ErrNotLeader) {
			return TxnResult{}, ErrNotLeader
		}
		return TxnResult{}, fmt.Errorf("raft apply failed: %w", err)
	}
	switch response := future.Response().(type) {
	case TxnResult:
		return response, nil
	case error:
		return TxnResult{}, response
	default:
		return TxnResult{}, fmt.Errorf("unexpected transaction response %T", response)
	}
}

// delete removes a key through raft consensus.
func (s *Server) delete(key string) error {
	return s.apply(Command{Type: CommandDelete, Key: []byte(key)})
}

// apply commits one command, which only the leader may do.
func (s *Server) apply(cmd Command) error {
	_, err := s.applyValue(cmd)

	return err
}

// applyValue commits one command and returns whatever its FSM handler reported,
// which for CommandSwap is the value it replaced.
func (s *Server) applyValue(cmd Command) ([]byte, error) {
	if IsReservedKey(cmd.Key) {
		return nil, fmt.Errorf("%w: %q", ErrReservedKey, cmd.Key)
	}
	if !s.leads() {
		return nil, ErrNotLeader
	}

	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, fmt.Errorf("marshal command: %w", err)
	}

	future := s.raft.Apply(data, applyTimeout)
	if err := future.Error(); err != nil {
		return nil, fmt.Errorf("raft apply failed: %w", err)
	}

	// The FSM reports a rejected command through the future's response, and a
	// swap reports the value it replaced the same way.
	switch response := future.Response().(type) {
	case error:
		return nil, response
	case []byte:
		return response, nil
	default:
		return nil, nil
	}
}

// get reads a value from the local store. It may return stale data on a
// follower; the client reads through the leader when it needs freshness.
func (s *Server) get(key string) ([]byte, error) {
	return s.fsm.Get(key)
}

// scan iterates over every key with the given prefix.
func (s *Server) scan(prefix, after string, fn func(key string, value []byte) error) error {
	return s.fsm.ScanFrom(prefix, after, fn)
}

// leaderAddr returns the advertise address of the current leader, empty while
// there is none.
func (s *Server) leaderAddr() string {
	if s.withdrawn.Load() {
		return ""
	}
	addr, _ := s.raft.LeaderWithID()
	return string(addr)
}

// leads reports whether this replica may propose: raft's leader, and not
// withdrawn. A refusal here comes before any proposal.
func (s *Server) leads() bool {
	return s.raft.State() == raft.Leader && !s.withdrawn.Load()
}

// leaderReadWait bounds how long a leader read waits to start its barrier.
const leaderReadWait = 5 * time.Second

// leaderRead reports whether this replica may serve a leader read, as a protocol
// code, empty meaning yes. The barrier commits through a quorum and applies every
// earlier entry first, which also covers a new leader's unapplied prior term.
func (s *Server) leaderRead() string {
	if s.withdrawn.Load() {
		return ErrCodeNotLeader
	}
	future := s.raft.Barrier(leaderReadWait)
	code := raftReadCode(future.Error())
	if applied, ok := future.(raft.IndexFuture); code == "" && ok {
		index := applied.Index()
		for last := s.authorityAppliedBarrier.Load(); last < index; last = s.authorityAppliedBarrier.Load() {
			if s.authorityAppliedBarrier.CompareAndSwap(last, index) {
				s.fsm.signalAuthorityApply()
				break
			}
		}
	}
	return code
}

type authorityReadBatch struct {
	done    chan struct{}
	waiters int
	code    string
}

type authorityReadQueue struct {
	mu      sync.Mutex
	active  bool
	pending *authorityReadBatch
}

func (s *Server) authorityRead(ctx context.Context) string {
	if s.withdrawn.Load() {
		return ErrCodeNotLeader
	}
	ctx, cancel := context.WithTimeout(ctx, leaderReadWait)
	defer cancel()
	return s.authorityQueue.wait(ctx, s.freshAuthorityRead)
}

func (q *authorityReadQueue) wait(ctx context.Context, barrier func() string) string {
	if ctx.Err() != nil {
		return ErrCodeBehind
	}
	q.mu.Lock()
	batch := q.pending
	if batch == nil {
		batch = &authorityReadBatch{done: make(chan struct{})}
	}
	batch.waiters++
	if q.active {
		q.pending = batch
	} else {
		q.active = true
		go q.run(batch, barrier)
	}
	q.mu.Unlock()

	defer func() {
		q.mu.Lock()
		batch.waiters--
		q.mu.Unlock()
	}()
	select {
	case <-batch.done:
		if ctx.Err() == nil {
			return batch.code
		}
	case <-ctx.Done():
	}
	return ErrCodeBehind
}

func (q *authorityReadQueue) run(batch *authorityReadBatch, barrier func() string) {
	for {
		batch.code = barrier()
		close(batch.done)

		q.mu.Lock()
		batch = q.pending
		q.pending = nil
		if batch == nil || batch.waiters == 0 {
			q.active = false
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
	}
}

func raftReadCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
		return ErrCodeNotLeader
	default:
		return ErrCodeBehind
	}
}

// LeaderKnown reports whether this replica observes a leader, from local raft
// state only so a partitioned replica answers false rather than blocking. A
// nil replica, or one whose raft node is not built yet, observes no leader.
func (s *Server) LeaderKnown() bool {
	if s == nil || !s.raftUp.Load() {
		return false
	}
	return s.raft.Leader() != ""
}

// status reports this replica's own view of the cluster: its raft state, the
// leader it currently observes and where that leader would be dialed, and
// its log position. It reads only local raft state, so it always succeeds —
// including while there is no leader to report.
func (s *Server) status() MetaStatus {
	stats := s.raft.Stats()
	leader := string(s.raft.Leader())

	return MetaStatus{
		NodeID:              strconv.FormatUint(uint64(s.cfg.NodeID), 10),
		State:               stats["state"],
		Leader:              leader,
		LeaderAddr:          s.leaderDialAddr(leader),
		Term:                stats["term"],
		CommitIndex:         stats["commit_index"],
		AppliedIndex:        stats["applied_index"],
		IsLeader:            s.raft.State() == raft.Leader,
		PlacementRetirement: true,
	}
}

// leaderDialAddr resolves a raft advertise address to the address this
// replica would dial it on, using the same routing table its own rpc traffic
// uses. It returns empty whenever that resolution adds nothing new: no
// leader, an address this replica's table does not name, or this replica's
// own address, since nothing dials itself.
func (s *Server) leaderDialAddr(leader string) string {
	if leader == "" {
		return ""
	}
	id, err := ParseRaftAddress(leader)
	if err != nil {
		return ""
	}
	route, err := s.cfg.Resolver.Route(id)
	if err != nil {
		return ""
	}
	return route.Addr.String()
}

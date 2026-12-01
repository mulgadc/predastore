package rpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/telemetry"
	"github.com/mulgadc/predastore/internal/transport"
	"golang.org/x/sync/singleflight"
)

// ErrPoolClosed is returned by Dial once the pool has been closed. A closed
// pool is not reusable: it never dials again, so callers that need to
// reconnect must build a new one.
var ErrPoolClosed = errors.New("connection pool closed")

// ErrDialResult is returned by Dial when a dial that reported no error handed
// back something other than a connection. It is a bug in the pool, surfaced as
// a failed dial so that it costs the caller one request rather than the node.
var ErrDialResult = errors.New("connection pool dial returned no connection")

// ErrPeerSilent is returned by Dial, without dialing, for a node whose last
// dial timed out, until a dial to it succeeds. One redial at a time runs in the
// background, so the caller loses a shard rather than waiting out a handshake.
var ErrPeerSilent = errors.New("peer did not answer its last dial; this dial was not attempted")

// maxStreamStalls is how many streams in a row may get no response at all
// before the pool drops the connection carrying them. One stall is ordinary
// and three in a row is not a connection worth keeping.
const maxStreamStalls = 3

// silentRedialTimeout bounds a redial to a node that is down. A peer that
// answers again completes a handshake well inside it, so the time from its
// return to its next shard is this bound plus the gap to the next request.
const silentRedialTimeout = 2 * time.Second

type PoolOption func(*ConnPool)

// WithDialTimeout bounds a single dial. It does not bound Dial, which stops
// when its own context does.
func WithDialTimeout(d time.Duration) PoolOption {
	return func(p *ConnPool) { p.dialTimeout = d }
}

// WithFailFastDial makes Dial fail at once for a listed node whose last dial
// timed out, until a dial to it succeeds. A gate gives it its blob nodes: a
// stripe meets its write floor without the silent holder, so waiting buys nothing.
func WithFailFastDial(nodes []config.NodeID) PoolOption {
	return func(p *ConnPool) {
		p.silent = make(map[config.NodeID]*silence, len(nodes))
		for _, id := range nodes {
			p.silent[id] = &silence{}
		}
	}
}

// silence is the fail-fast state of one listed node, guarded by the pool's mu.
// err is the last dial timeout and is nil while the node answers. joins counts
// calls into the group and placed counts connections placed for the node.
type silence struct {
	err       error
	since     time.Time
	redialing bool
	joins     int
	waiting   int
	placed    uint64
}

// pooled is a connection, which side opened it, and the run of streams it has
// answered nothing on. Both ends of a pair know both node ids, so the side that
// opened one is all the extra input the simultaneous-open tiebreak needs.
type pooled struct {
	conn   transport.Conn
	dialed bool
	stalls int
}

// ConnPool holds one connection per peer node, whichever side opened it, and
// owns every connection it holds: nothing else closes one, and a connection
// leaves only through Evict or Close.
//
// It is keyed by node id rather than address so that a connection accepted
// from a peer and one dialed to it are the same entry on either transport.
type ConnPool struct {
	source      config.NodeID
	res         *Resolver
	dialTimeout time.Duration
	sf          singleflight.Group

	// silent holds a fail-fast state for each node named by WithFailFastDial.
	// Its keys are fixed at construction; the states are guarded by mu.
	silent map[config.NodeID]*silence

	// waitWhileSilent makes Dial wait on a dial to a node that is down rather
	// than fail fast. Tests set it to reach the record of that defect.
	waitWhileSilent bool

	mu     sync.RWMutex
	conns  map[config.NodeID]pooled
	serve  func(transport.Conn)
	closed bool

	// unregisterMetrics detaches the connection gauge when the pool closes, so
	// a collection never observes a pool that is gone.
	unregisterMetrics func() error
}

func NewConnPool(source config.NodeID, res *Resolver, opts ...PoolOption) *ConnPool {
	const defaultDialTimeout = 15 * time.Second
	p := &ConnPool{
		source:      source,
		res:         res,
		dialTimeout: defaultDialTimeout,
		conns:       make(map[config.NodeID]pooled),
	}
	for _, opt := range opts {
		opt(p)
	}

	// Reporting is not worth failing a node over: it carries traffic either way.
	unregister, err := telemetry.RegisterPoolGauges(uint64(source), p.heldCount)
	if err != nil {
		slog.Warn("failed to register connection pool metrics", "node", source, "error", err)
	} else {
		p.unregisterMetrics = unregister
	}
	return p
}

// heldCount is how many peers the pool is currently in contact with. Read on
// every metrics collection, so it takes the lock and counts a map bounded by
// the size of the cluster, and does nothing else.
func (p *ConnPool) heldCount() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return int64(len(p.conns))
}

// OnDial registers what the pool hands each connection it dials to, so that
// streams the peer opens on one are answered. A pool with nothing registered
// carries only what this node sends over what it dialed, which is what a
// caller that runs no server of its own wants.
func (p *ConnPool) OnDial(serve func(transport.Conn)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.serve = serve
}

// Dial returns the connection to a node, opening one if the pool holds none.
// The transport comes off the route, so dialing is a table lookup and nothing
// else; concurrent dials to one peer collapse onto a single connection.
func (p *ConnPool) Dial(ctx context.Context, remote config.NodeID) (transport.Conn, error) {
	if conn, err := p.held(remote); conn != nil || err != nil {
		return conn, err
	}

	key := strconv.FormatUint(uint64(remote), 10)
	dial := func() (any, error) { return p.dial(remote) }

	s := p.silent[remote]
	if s == nil {
		return p.await(ctx, p.sf.DoChan(key, dial))
	}

	// The check and the join are one step under mu. Only a dial marks a node
	// down, and it takes mu to do so, so no dial times out between the two.
	p.mu.Lock()
	if s.err != nil && !p.waitWhileSilent {
		// The last timeout is text, not wrapped: this dial did not time out,
		// and a caller that checks for a timeout must not count it as one.
		err := fmt.Errorf("dial node %d: %w (last dial %s ago: %s)", remote, ErrPeerSilent, time.Since(s.since).Round(time.Millisecond), s.err.Error())
		if !s.redialing {
			s.redialing = true
			s.joins++
			// Only the caller that starts the redial registers with the
			// group, so a long outage leaves no waiter behind per call.
			go p.endRedial(s, p.sf.DoChan(key, dial))
		}
		p.mu.Unlock()
		return nil, err
	}
	waitingWhileDown := s.err != nil
	s.waiting++
	s.joins++
	ch := p.sf.DoChan(key, dial)
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		s.waiting--
		p.mu.Unlock()
	}()
	if waitingWhileDown {
		start := time.Now()
		defer func() {
			slog.Warn("callers waited for a dial to a silent peer",
				"node", remote, "waited", 1, "wait_ms", time.Since(start).Milliseconds())
		}()
	}
	return p.await(ctx, ch)
}

// await is the result of the dial a caller joined, or its own context's end.
func (p *ConnPool) await(ctx context.Context, ch <-chan singleflight.Result) (transport.Conn, error) {
	select {
	case res := <-ch:
		// A failed dial carries no connection, so the assertion below only
		// holds once the error is out of the way.
		if res.Err != nil {
			return nil, res.Err
		}
		conn, ok := res.Val.(transport.Conn)
		if !ok {
			return nil, ErrDialResult
		}
		return conn, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// dial opens a connection to a node and offers it to the pool. It runs
// detached from every caller, so only its own result marks a node silent.
func (p *ConnPool) dial(remote config.NodeID) (any, error) {
	s := p.silent[remote]
	var placed uint64
	bound := p.dialTimeout
	if s != nil {
		p.mu.RLock()
		placed = s.placed
		if s.err != nil {
			bound = min(bound, silentRedialTimeout)
		}
		p.mu.RUnlock()
	}

	if conn, err := p.held(remote); conn != nil || err != nil {
		return conn, err
	}

	route, err := p.res.Route(remote)
	if err != nil {
		return nil, err
	}

	dialCtx, cancelTimeout := context.WithTimeout(context.Background(), bound)
	conn, err := route.Transport.Dial(dialCtx, route.Addr)
	cancelTimeout()
	if err != nil {
		err = fmt.Errorf("dial node %d: %w", remote, err)
		if s != nil && isDialTimeout(err) {
			p.markSilent(remote, s, err, placed)
		}
		return nil, err
	}

	// Losing the tiebreak leaves the peer's connection in the pool and this
	// one owned here, so it is closed rather than returned.
	kept, ok := p.insert(remote, conn, true)
	if !ok {
		conn.Close()
	}
	if kept == nil {
		return nil, ErrPoolClosed
	}
	if kept == conn {
		p.serveDialed(conn)
	}
	return kept, nil
}

// endRedial lets the next fail-fast Dial start a redial once this one ends. The
// group forgets a key before it delivers the result, so a later DoChan always
// starts a new dial rather than joining one that has finished.
func (p *ConnPool) endRedial(s *silence, ch <-chan singleflight.Result) {
	<-ch
	p.mu.Lock()
	s.redialing = false
	p.mu.Unlock()
}

// markSilent records a dial to a listed node that timed out. A connection
// placed for the node since the dial began makes the timeout stale. Only the
// first timeout after the node answered is logged.
func (p *ConnPool) markSilent(remote config.NodeID, s *silence, err error, placed uint64) {
	p.mu.Lock()
	if s.placed != placed {
		p.mu.Unlock()
		return
	}
	first := s.err == nil
	if first {
		s.since = time.Now()
	}
	s.err = err
	waited := s.waiting
	p.mu.Unlock()

	if first {
		slog.Warn("peer dial timed out, failing fast until a dial succeeds",
			"node", remote, "waited", waited, "err", err)
	}
}

// isDialTimeout reports a dial that got no answer: the transport's handshake
// timed out, or the pool's own dial deadline passed. A refused or rejected
// dial fails fast already, so it is not worth remembering.
func isDialTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// Donate offers an accepted connection to the pool, which takes ownership when
// its remote names a node. A false return leaves the caller owning it: a peer
// dialing from an ephemeral socket names no node, so nothing would ever ask,
// and a donation that loses the tiebreak is still the peer's to use inbound.
func (p *ConnPool) Donate(c transport.Conn) bool {
	remote, ok := p.res.NodeAt(c.RemoteAddr())
	if !ok {
		return false
	}
	_, ok = p.insert(remote, c, false)
	return ok
}

// held is the live connection to a node, if the pool holds one.
func (p *ConnPool) held(remote config.NodeID) (transport.Conn, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, ErrPoolClosed
	}
	if e, ok := p.conns[remote]; ok && e.conn.Context().Err() == nil {
		return e.conn, nil
	}
	return nil, nil
}

// Dialed is every connection the pool opened itself. A server starting after a
// dial needs them: OnDial fires once, so a pool entry is the only record that a
// connection was dialed while nothing was there to serve it.
func (p *ConnPool) Dialed() []transport.Conn {
	p.mu.RLock()
	defer p.mu.RUnlock()
	conns := make([]transport.Conn, 0, len(p.conns))
	for _, e := range p.conns {
		if e.dialed {
			conns = append(conns, e.conn)
		}
	}
	return conns
}

// insert offers a connection to a peer's slot and reports what the pool holds
// afterwards, plus whether that is c. Each end keeps the connection the lower
// node id dialed, which they compute alike; anything else is last-write-wins. A
// displaced connection is closed, a rejected one is left to its caller.
//
// An empty slot takes whatever arrived, including a connection the peer opened
// that the tiebreak would otherwise hand back. Holding none is worse than
// holding the wrong one: eviction empties the slot, and a node whose own dial
// is failing would then refuse the working connection its peer was offering it
// and have no way to send at all. Our dial displaces it when it lands.
func (p *ConnPool) insert(remote config.NodeID, c transport.Conn, dialed bool) (transport.Conn, bool) {
	kept, ok, answered, down := p.place(remote, c, dialed)
	if answered {
		slog.Info("peer answers again", "node", remote, "down_ms", down.Milliseconds())
	}
	return kept, ok
}

// place is insert under the lock. A connection placed for a node marked silent
// ends its silence, and place reports that and how long it lasted.
func (p *ConnPool) place(remote config.NodeID, c transport.Conn, dialed bool) (kept transport.Conn, ok, answered bool, down time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, false, false, 0
	}

	preferred := p.source < remote
	e, held := p.conns[remote]
	switch {
	case held && e.conn != c:
		if e.dialed != dialed && e.conn.Context().Err() == nil && e.dialed == preferred {
			return e.conn, false, false, 0
		}
		e.conn.Close()
	}
	p.conns[remote] = pooled{conn: c, dialed: dialed}
	if s := p.silent[remote]; s != nil {
		s.placed++
		if s.err != nil {
			answered, down = true, time.Since(s.since)
			s.err = nil
		}
	}
	return c, true, answered, down
}

// serveDialed hands a freshly dialed connection to whoever answers streams on
// this node, so the peer can send over it too.
func (p *ConnPool) serveDialed(c transport.Conn) {
	p.mu.RLock()
	serve := p.serve
	p.mu.RUnlock()
	if serve != nil {
		serve(c)
	}
}

// noteStall records a stream that got no response on c, evicting the connection
// once the run of them reaches maxStreamStalls. A connection can be alive at
// the transport and answer nothing at this layer, and this is the only evidence
// of it there is.
func (p *ConnPool) noteStall(c transport.Conn) {
	p.mu.Lock()
	remote, e, ok := p.entry(c)
	if !ok {
		p.mu.Unlock()
		return
	}
	e.stalls++
	if e.stalls < maxStreamStalls {
		p.conns[remote] = e
		p.mu.Unlock()
		return
	}
	delete(p.conns, remote)
	p.mu.Unlock()

	telemetry.RecordRPCEviction(context.Background(), uint64(remote), telemetry.EvictionStall)
	slog.Warn("evicting unresponsive connection",
		"node", remote,
		"addr", c.RemoteAddr(),
		"stalls", e.stalls)
	c.Close()
}

// noteFailure records a connection that could not carry a stream at all. A dead
// transport is dropped at once; one that still looks alive is counted, since it
// is worth no more than a connection that opens streams and answers nothing.
func (p *ConnPool) noteFailure(c transport.Conn) {
	if c.Context().Err() != nil {
		p.Evict(c)
		return
	}
	p.noteStall(c)
}

// noteProgress clears the run of stalls on c: a connection that answered is
// being serviced, whatever came before it.
func (p *ConnPool) noteProgress(c transport.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if remote, e, ok := p.entry(c); ok && e.stalls != 0 {
		e.stalls = 0
		p.conns[remote] = e
	}
}

// entry finds the slot holding c. The pool holds one connection per peer, so
// the scan is over the peers of a single node.
func (p *ConnPool) entry(c transport.Conn) (config.NodeID, pooled, bool) {
	for remote, e := range p.conns {
		if e.conn == c {
			return remote, e, true
		}
	}
	return 0, pooled{}, false
}

// Evict drops a connection and closes it. It is the only way a connection
// leaves the pool short of Close, so both the dialing and the accepting side
// release one through here.
func (p *ConnPool) Evict(c transport.Conn) {
	p.mu.Lock()
	remote, _, held := p.entry(c)
	if held {
		delete(p.conns, remote)
	}
	p.mu.Unlock()

	// Only a connection the pool was holding is an eviction. Closing one it
	// never had is the caller tidying up, and counting it would report peers
	// dropping that never were.
	if held {
		reason := telemetry.EvictionClosed
		if c.Context().Err() != nil {
			reason = telemetry.EvictionError
		}
		telemetry.RecordRPCEviction(context.Background(), uint64(remote), reason)
	}
	c.Close()
}

// Close closes every pooled connection. It is idempotent, and whoever built
// the node calls it once both its server and its client have stopped.
func (p *ConnPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	conns := p.conns
	unregister := p.unregisterMetrics
	p.unregisterMetrics = nil
	p.conns = make(map[config.NodeID]pooled)
	p.mu.Unlock()

	if unregister != nil {
		if err := unregister(); err != nil {
			slog.Warn("failed to unregister connection pool metrics", "node", p.source, "error", err)
		}
	}

	errs := make([]error, 0, len(conns))
	for _, e := range conns {
		if err := e.conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

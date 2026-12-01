package rpc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/transport"
)

// handshakeTimeoutError is what a QUIC dial to a peer that never answers returns.
type handshakeTimeoutError struct{}

func (handshakeTimeoutError) Error() string   { return "timeout: no recent network activity" }
func (handshakeTimeoutError) Timeout() bool   { return true }
func (handshakeTimeoutError) Temporary() bool { return true }

var _ net.Error = handshakeTimeoutError{}

type dialOutcome struct {
	conn transport.Conn
	err  error
}

// scriptedTransport holds each dial until the test sends its outcome, and
// counts the dials. The channel is unbuffered, so a send proves a dial is open.
type scriptedTransport struct {
	*transport.PipeTransport

	calls    atomic.Int32
	outcomes chan dialOutcome
	stop     chan struct{}

	mu     sync.Mutex
	bounds []time.Duration
}

func (s *scriptedTransport) Dial(ctx context.Context, _ net.Addr) (transport.Conn, error) {
	s.calls.Add(1)
	if deadline, ok := ctx.Deadline(); ok {
		s.mu.Lock()
		s.bounds = append(s.bounds, time.Until(deadline))
		s.mu.Unlock()
	}
	select {
	case o := <-s.outcomes:
		return o.conn, o.err
	case <-s.stop:
		return nil, transport.ErrTransportClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

var _ transport.Transport = (*scriptedTransport)(nil)

// failFastRig is a pool on node 1 whose dials to nodes 2 and 3 go through one
// scripted transport. peer is node 2's address, so a connection from peerConn
// names node 2 when it is donated.
type failFastRig struct {
	pool *ConnPool
	tr   *scriptedTransport
	peer *transport.PipeTransport
	t    testing.TB
}

func newFailFastRig(t testing.TB, opts ...PoolOption) *failFastRig {
	t.Helper()
	own := transport.NewPipeTransport(t.Name(), 1)
	peer := transport.NewPipeTransport(t.Name(), 2)
	ln, err := peer.Listen()
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close(); _ = own.Close(); _ = peer.Close() })
	go func() {
		for {
			if _, err := ln.Accept(context.Background()); err != nil {
				return
			}
		}
	}()

	tr := &scriptedTransport{PipeTransport: own, outcomes: make(chan dialOutcome), stop: make(chan struct{})}
	t.Cleanup(func() { close(tr.stop) })
	res := &Resolver{
		routes: map[config.NodeID]Route{
			2: {Transport: tr, Addr: peer.Addr()},
			3: {Transport: tr, Addr: peer.Addr()},
		},
		nodes: map[addrKey]config.NodeID{addrKeyOf(peer.Addr()): 2},
	}
	pool := NewConnPool(1, res, opts...)
	t.Cleanup(func() { _ = pool.Close() })
	return &failFastRig{pool: pool, tr: tr, peer: peer, t: t}
}

// peerConn is a live connection to node 2's address, not yet in the pool.
func (r *failFastRig) peerConn() transport.Conn {
	r.t.Helper()
	conn, err := r.tr.PipeTransport.Dial(context.Background(), r.peer.Addr())
	if err != nil {
		r.t.Fatalf("pipe dial: %v", err)
	}
	r.t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// dialAsync runs Dial in the background and hands back its result.
func (r *failFastRig) dialAsync(ctx context.Context, node config.NodeID) <-chan dialOutcome {
	out := make(chan dialOutcome, 1)
	go func() {
		conn, err := r.pool.Dial(ctx, node)
		out <- dialOutcome{conn, err}
	}()
	return out
}

func (r *failFastRig) waiting(node config.NodeID) int {
	r.pool.mu.RLock()
	defer r.pool.mu.RUnlock()
	return r.pool.silent[node].waiting
}

func (r *failFastRig) joins(node config.NodeID) int {
	r.pool.mu.RLock()
	defer r.pool.mu.RUnlock()
	return r.pool.silent[node].joins
}

func (r *failFastRig) redialing(node config.NodeID) bool {
	r.pool.mu.RLock()
	defer r.pool.mu.RUnlock()
	return r.pool.silent[node].redialing
}

// timeOutFirstDial makes one caller's dial to node 2 time out, which marks it
// silent, and checks that caller got the timeout itself.
func (r *failFastRig) timeOutFirstDial() {
	r.t.Helper()
	first := r.dialAsync(context.Background(), 2)
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	got := <-first
	if got.err == nil || errors.Is(got.err, ErrPeerSilent) || !isDialTimeout(got.err) {
		r.t.Fatalf("first dial: got %v, want the handshake timeout", got.err)
	}
}

// logRecords collects the default logger's records for one test.
type logRecords struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (l *logRecords) Enabled(context.Context, slog.Level) bool { return true }
func (l *logRecords) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *logRecords) WithGroup(string) slog.Handler            { return l }
func (l *logRecords) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recs = append(l.recs, r.Clone())
	return nil
}

var _ slog.Handler = (*logRecords)(nil)

func recordLogs(t *testing.T) *logRecords {
	t.Helper()
	l := &logRecords{}
	previous := slog.Default()
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return l
}

// with is every record whose message starts with prefix.
func (l *logRecords) with(prefix string) []slog.Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []slog.Record
	for _, r := range l.recs {
		if strings.HasPrefix(r.Message, prefix) {
			out = append(out, r)
		}
	}
	return out
}

func attr(r slog.Record, key string) slog.Value {
	var v slog.Value
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			v = a.Value
			return false
		}
		return true
	})
	return v
}

const (
	logTimedOut = "peer dial timed out"
	logAnswers  = "peer answers again"
	logWaited   = "callers waited for a dial to a silent peer"
)

// After one dial to a listed node times out, Dial fails at once without dialing,
// and one redial at a time runs in the background until one connects.
func TestDialFailsFastAfterADialTimesOut(t *testing.T) {
	logs := recordLogs(t)
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))
	r.timeOutFirstDial()

	start := time.Now()
	_, err := r.pool.Dial(context.Background(), 2)
	if !errors.Is(err, ErrPeerSilent) {
		t.Fatalf("dial 2: got %v, want ErrPeerSilent", err)
	}
	// This dial was not attempted, so it must not read as a timeout.
	if isDialTimeout(err) {
		t.Fatalf("dial 2: %v reads as a dial timeout", err)
	}
	waitFor(t, "the background redial", func() bool { return r.tr.calls.Load() == 2 })

	for i := 3; i <= 100; i++ {
		if _, err := r.pool.Dial(context.Background(), 2); !errors.Is(err, ErrPeerSilent) {
			t.Fatalf("dial %d: got %v, want ErrPeerSilent", i, err)
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("99 fail-fast dials took %s", elapsed)
	}
	if calls := r.tr.calls.Load(); calls != 2 {
		t.Fatalf("100 Dial calls made %d transport dials, want 2", calls)
	}
	if joins := r.joins(2); joins != 2 {
		t.Fatalf("100 Dial calls joined the group %d times, want 2: the first dial and one redial", joins)
	}

	conn := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: conn}
	waitFor(t, "the node to answer again", func() bool { return len(logs.with(logAnswers)) == 1 })

	got, err := r.pool.Dial(context.Background(), 2)
	if err != nil || got != conn {
		t.Fatalf("dial 101: got %v, %v; want the redialed connection", got, err)
	}

	timedOut := logs.with(logTimedOut)
	if len(timedOut) != 1 || timedOut[0].Level != slog.LevelWarn {
		t.Fatalf("got %d %q records, want one WARN", len(timedOut), logTimedOut)
	}
	if w := attr(timedOut[0], "waited").Int64(); w != 1 {
		t.Fatalf("timeout record waited=%d, want 1 (the first caller)", w)
	}
	if n := len(logs.with(logWaited)); n != 0 {
		t.Fatalf("got %d %q records, want none", n, logWaited)
	}
}

// A redial that times out again keeps the node down and lets the next Dial
// start another, so an outage of any length leaves one redial at a time.
func TestRedialThatTimesOutAllowsTheNextRedial(t *testing.T) {
	logs := recordLogs(t)
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))
	r.timeOutFirstDial()

	for round := 2; round <= 4; round++ {
		if _, err := r.pool.Dial(context.Background(), 2); !errors.Is(err, ErrPeerSilent) {
			t.Fatalf("round %d: got %v, want ErrPeerSilent", round, err)
		}
		r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
		waitFor(t, "the redial to end", func() bool { return !r.redialing(2) })
	}
	if calls := r.tr.calls.Load(); calls != 4 {
		t.Fatalf("got %d transport dials, want 4", calls)
	}
	if n := len(logs.with(logTimedOut)); n != 1 {
		t.Fatalf("an outage logged %d %q records, want 1", n, logTimedOut)
	}
}

// Only listed nodes fail fast: a gate's dial to a meta node that timed out is
// tried again by the next caller.
func TestUnlistedNodeIsRedialedAfterATimeout(t *testing.T) {
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))

	first := r.dialAsync(context.Background(), 3)
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	if got := <-first; !isDialTimeout(got.err) {
		t.Fatalf("first dial: got %v, want the timeout", got.err)
	}

	second := r.dialAsync(context.Background(), 3)
	conn := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: conn}
	if got := <-second; got.err != nil || got.conn != conn {
		t.Fatalf("second dial: got %v, %v; want a new connection", got.conn, got.err)
	}
}

// A pool built without the option dials again after a timeout, as it always did.
func TestPoolWithoutFailFastRedialsAfterATimeout(t *testing.T) {
	r := newFailFastRig(t)

	first := r.dialAsync(context.Background(), 2)
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	if got := <-first; !isDialTimeout(got.err) {
		t.Fatalf("first dial: got %v, want the timeout", got.err)
	}

	second := r.dialAsync(context.Background(), 2)
	conn := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: conn}
	if got := <-second; got.err != nil || got.conn != conn {
		t.Fatalf("second dial: got %v, %v; want a new connection", got.conn, got.err)
	}
}

// A caller whose own context ends does not mark the node down: the dial goes
// on without it, and the next caller waits for that dial.
func TestCallerDeadlineDoesNotMarkTheNodeDown(t *testing.T) {
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))

	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	if _, err := r.pool.Dial(ctx, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired caller: got %v, want its own deadline", err)
	}

	second := r.dialAsync(context.Background(), 2)
	conn := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: conn}
	if got := <-second; got.err != nil || got.conn != conn {
		t.Fatalf("second dial: got %v, %v; want the connection", got.conn, got.err)
	}
	if calls := r.tr.calls.Load(); calls != 1 {
		t.Fatalf("got %d transport dials, want the one both callers shared", calls)
	}
}

// A refused dial already fails fast, so it does not mark the node down.
func TestRefusedDialDoesNotMarkTheNodeDown(t *testing.T) {
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))

	first := r.dialAsync(context.Background(), 2)
	r.tr.outcomes <- dialOutcome{err: transport.ErrNoListener}
	if got := <-first; !errors.Is(got.err, transport.ErrNoListener) {
		t.Fatalf("first dial: got %v, want ErrNoListener", got.err)
	}

	second := r.dialAsync(context.Background(), 2)
	conn := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: conn}
	if got := <-second; got.err != nil || got.conn != conn {
		t.Fatalf("second dial: got %v, %v; want a new connection", got.conn, got.err)
	}
}

// A connection the peer opens ends the silence as a redial does.
func TestDonatedConnectionEndsTheSilence(t *testing.T) {
	logs := recordLogs(t)
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))
	r.timeOutFirstDial()

	conn := r.peerConn()
	if !r.pool.Donate(conn) {
		t.Fatal("pool refused the donation")
	}
	got, err := r.pool.Dial(context.Background(), 2)
	if err != nil || got != conn {
		t.Fatalf("dial: got %v, %v; want the donated connection", got, err)
	}
	if n := len(logs.with(logAnswers)); n != 1 {
		t.Fatalf("got %d %q records, want 1", n, logAnswers)
	}

	// The silence is over, so a dial after this connection drops is waited on.
	r.pool.Evict(conn)
	next := r.dialAsync(context.Background(), 2)
	fresh := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: fresh}
	if got := <-next; got.err != nil || got.conn != fresh {
		t.Fatalf("dial after eviction: got %v, %v; want a new connection", got.conn, got.err)
	}
}

// A redial that connects after the pool closed hands nothing back and closes
// the connection, and the redial ends.
func TestCloseDuringARedial(t *testing.T) {
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))
	r.timeOutFirstDial()

	if _, err := r.pool.Dial(context.Background(), 2); !errors.Is(err, ErrPeerSilent) {
		t.Fatalf("got %v, want ErrPeerSilent", err)
	}
	waitFor(t, "the redial to reach the transport", func() bool { return r.tr.calls.Load() == 2 })
	if err := r.pool.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	conn := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: conn}
	waitFor(t, "the redial to end", func() bool { return !r.redialing(2) })

	if conn.Context().Err() == nil {
		t.Fatal("the closed pool kept the redialed connection open")
	}
	if _, err := r.pool.Dial(context.Background(), 2); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("got %v, want ErrPoolClosed", err)
	}
}

// The timeout record counts every caller that waited out the first dial, and
// a caller that waits on a dial while the node is down logs the defect.
func TestCallersThatWaitOnASilentPeerAreCounted(t *testing.T) {
	logs := recordLogs(t)
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))

	results := make([]<-chan dialOutcome, 10)
	for i := range results {
		results[i] = r.dialAsync(context.Background(), 2)
	}
	waitFor(t, "10 callers on the first dial", func() bool { return r.joins(2) == 10 && r.waiting(2) == 10 })
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	for _, res := range results {
		if got := <-res; !isDialTimeout(got.err) {
			t.Fatalf("caller: got %v, want the timeout", got.err)
		}
	}
	timedOut := logs.with(logTimedOut)
	if len(timedOut) != 1 {
		t.Fatalf("got %d %q records, want 1", len(timedOut), logTimedOut)
	}
	if w := attr(timedOut[0], "waited").Int64(); w != 10 {
		t.Fatalf("timeout record waited=%d, want 10", w)
	}

	r.pool.mu.Lock()
	r.pool.waitWhileSilent = true
	r.pool.mu.Unlock()
	waiter := r.dialAsync(context.Background(), 2)
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	<-waiter
	waited := logs.with(logWaited)
	if len(waited) != 1 || waited[0].Level != slog.LevelWarn {
		t.Fatalf("got %d %q records, want one WARN", len(waited), logWaited)
	}
	if w := attr(waited[0], "waited").Int64(); w != 1 {
		t.Fatalf("defect record waited=%d, want 1", w)
	}
}

// No caller waits on a redial: a caller either joined the dial that timed out,
// or it fails fast. Callers race the first timeout, and the redial they start
// is never answered, so a caller that joined it would not return.
func TestNoCallerWaitsOnARedial(t *testing.T) {
	for round := range 200 {
		t.Run(strconv.Itoa(round), func(t *testing.T) { noCallerWaitsOnARedial(t) })
	}
}

func noCallerWaitsOnARedial(t *testing.T) {
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}), WithDialTimeout(time.Minute))
	start := make(chan struct{})
	results := make(chan error, 20)
	for range 20 {
		go func() {
			<-start
			_, err := r.pool.Dial(context.Background(), 2)
			results <- err
		}()
	}
	close(start)
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	for range 20 {
		select {
		case err := <-results:
			if !errors.Is(err, ErrPeerSilent) && !isDialTimeout(err) {
				t.Fatalf("got %v, want the timeout or ErrPeerSilent", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a caller waited on the redial")
		}
	}
}

// A timeout from a redial that began before a donation is stale: the donated
// connection ended the silence, so a dial after it drops is waited on.
func TestStaleTimeoutAfterADonationIsIgnored(t *testing.T) {
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}))
	r.timeOutFirstDial()
	if _, err := r.pool.Dial(context.Background(), 2); !errors.Is(err, ErrPeerSilent) {
		t.Fatalf("got %v, want ErrPeerSilent", err)
	}
	waitFor(t, "the redial to reach the transport", func() bool { return r.tr.calls.Load() == 2 })

	donated := r.peerConn()
	if !r.pool.Donate(donated) {
		t.Fatal("pool refused the donation")
	}
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	waitFor(t, "the redial to end", func() bool { return !r.redialing(2) })

	r.pool.Evict(donated)
	next := r.dialAsync(context.Background(), 2)
	fresh := r.peerConn()
	r.tr.outcomes <- dialOutcome{conn: fresh}
	if got := <-next; got.err != nil || got.conn != fresh {
		t.Fatalf("dial after eviction: got %v, %v; want a new connection", got.conn, got.err)
	}
}

// BenchmarkDialFailFastParallel is Dial to a silent node from many callers at
// once: each call takes the pool's lock and returns ErrPeerSilent.
func BenchmarkDialFailFastParallel(b *testing.B) {
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(previous) })
	r := newFailFastRig(b, WithFailFastDial([]config.NodeID{2}))
	r.timeOutFirstDial()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := r.pool.Dial(context.Background(), 2); !errors.Is(err, ErrPeerSilent) {
				b.Errorf("got %v, want ErrPeerSilent", err)
				return
			}
		}
	})
}

// A redial to a node that is down gets the short bound, and the first dial
// keeps the pool's own, so a node that answers again gets shards soon after.
func TestRedialToADownNodeHasTheShortBound(t *testing.T) {
	r := newFailFastRig(t, WithFailFastDial([]config.NodeID{2}), WithDialTimeout(time.Minute))
	r.timeOutFirstDial()
	if _, err := r.pool.Dial(context.Background(), 2); !errors.Is(err, ErrPeerSilent) {
		t.Fatalf("got %v, want ErrPeerSilent", err)
	}
	r.tr.outcomes <- dialOutcome{err: handshakeTimeoutError{}}
	waitFor(t, "the redial to end", func() bool { return !r.redialing(2) })

	r.tr.mu.Lock()
	bounds := slices.Clone(r.tr.bounds)
	r.tr.mu.Unlock()
	if len(bounds) != 2 {
		t.Fatalf("got %d dial bounds, want 2", len(bounds))
	}
	if bounds[0] <= silentRedialTimeout {
		t.Fatalf("first dial bound %s, want the pool's dial timeout", bounds[0])
	}
	if bounds[1] > silentRedialTimeout {
		t.Fatalf("redial bound %s, want at most %s", bounds[1], silentRedialTimeout)
	}
}

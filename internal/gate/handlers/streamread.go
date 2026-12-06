// The read used to buffer every shard and then join into a second buffer, so a
// GET peaked near twice the object and a large one took the process out. This
// reads a stripe at a time and reconstructs it before emitting it, so the
// working set is a fixed number of blocks and a shard lost part way through is
// still recoverable — the bytes it would have supplied have not been sent yet.

package handlers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/reedsolomon"
	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/telemetry"
)

// stripeReader serves an object one stripe at a time from its shard streams.
//
// Parity is opened only when a data shard is missing, and opened at the offset
// the read has reached rather than from the start, so a healthy read costs k
// shards and a degraded one pays for parity only from the point it went wrong.
type stripeReader struct {
	bc         BlobClient
	objectHash [32]byte
	place      ObjectToShardNodes
	handoff    config.NodeID
	lay        layout
	enc        reedsolomon.Encoder
	total      int

	blocks *blockSet // the whole working set: total buffers of one block
	stripe [][]byte  // per-stripe view, zero length where a shard is missing
	src    []io.ReadCloser
	dead   []bool
	clk    clock

	// lastErr is each shard's latest error, kept for the log line of a stripe
	// that stays short after its retries.
	lastErr []error

	// backoff is the wait before each retry round of a stripe that is short.
	backoff func(round int) time.Duration
	noRetry bool
	// retries counts the reopen rounds spent across the whole read. The budget
	// is per request, so the added wait does not grow with the object.
	retries int

	// reading counts the block reads that may still be writing into the working
	// set. The buffers are pooled, so they go back only when it is zero: a read
	// abandoned by a cancelled request must not land in another request's block.
	reading atomic.Int64

	progress []*shardProgress

	offset        int64
	failures      []shardFailure
	reconstructed int
}

// stripeOption adjusts a reader at construction. It exists for the time source:
// the hedge policy is the one part of the read whose correctness is a statement
// about clocks, so it has to be testable without one.
type stripeOption func(*stripeReader)

func withClock(c clock) stripeOption {
	return func(r *stripeReader) { r.clk = c }
}

// withoutShardRetry keeps a short stripe failing at once. Multipart completion
// and server-side copy use it: their wait would grow with the object.
func withoutShardRetry() stripeOption {
	return func(r *stripeReader) { r.noRetry = true }
}

// withStart begins the read at the stripe holding an object offset rather than
// at the start of the object, so a range costs the stripes it touches instead
// of everything before it. The caller gets the bytes from that stripe boundary
// on, and is the one that knows how many of them to drop.
//
// It aligns through the layout because the last stripe is short: rounding by
// the block size would land in the wrong place there.
func withStart(objectOffset int64) stripeOption {
	return func(r *stripeReader) { _, r.offset = r.lay.stripeStart(objectOffset) }
}

func newStripeReader(
	ctx context.Context, bc BlobClient, cfg Config,
	objectHash [32]byte, place ObjectToShardNodes, handoff config.NodeID,
	opts ...stripeOption,
) (*stripeReader, error) {
	enc, err := reedsolomon.New(cfg.DataShards, cfg.ParityShards)
	if err != nil {
		return nil, err
	}

	total := cfg.TotalShards()
	lay := newLayout(cfg.DataShards, place.Size, place.BlockSize)
	r := &stripeReader{
		bc: bc, objectHash: objectHash, place: place, handoff: handoff,
		lay: lay, enc: enc, total: total,
		blocks:   newBlockSet(total, lay.blockSize),
		stripe:   make([][]byte, total),
		src:      make([]io.ReadCloser, total),
		dead:     make([]bool, total),
		lastErr:  make([]error, total),
		progress: make([]*shardProgress, total),
		clk:      wallClock{},
		backoff:  cfg.shardRetryBackoff,
	}
	if r.backoff == nil {
		r.backoff = jitteredShardRetryDelay
	}
	for i := range total {
		r.progress[i] = &shardProgress{}
	}
	for _, opt := range opts {
		opt(r)
	}
	// Only the data blocks are taken up front. They are needed whether or not
	// their shard answers, because a lost one is reconstructed back into its own
	// buffer; a parity block is taken when parity is actually opened.
	for i := range cfg.DataShards {
		r.blocks.at(i)
	}

	// Only the data shards are opened. Opening parity here would double the
	// traffic of every healthy read for a fallback that is usually not needed.
	//
	// The opens are hedged like the reads that follow them. A node that accepts
	// a connection and then says nothing costs shardOpenTimeout, and paying five
	// seconds of that on every GET is exactly the availability loss parity is
	// there to prevent.
	//
	// The start offset is read once here rather than inside the goroutines: an
	// open the constructor gave up on outlives it, and the stripes that follow
	// advance the same field.
	nodes := place.AllNodes()
	from := r.offset
	opens := make(chan openResult, cfg.DataShards)
	for i := range cfg.DataShards {
		go func() {
			rc, openErr := r.open(ctx, i, nodes[i], from)
			opens <- openResult{index: i, rc: rc, err: openErr}
		}()
	}

	// The clock starts at the first shard that answers, not at the request. A
	// straggler is only a straggler next to a peer that has already landed;
	// started at the request, the same delay would abandon every shard of a
	// uniformly slow cluster and fail a read that was merely going to be slow.
	var straggling <-chan time.Time
	hedging := false
	opened := make([]bool, cfg.DataShards)
	waiting := cfg.DataShards
	for waiting > 0 {
		select {
		case res := <-opens:
			waiting--
			opened[res.index] = true
			if res.err != nil {
				r.fail(ctx, res.index, nodes[res.index], res.err, 0)

				continue
			}
			r.src[res.index] = res.rc
			if !hedging {
				hedging = true
				var stop func()
				straggling, stop = r.clk.NewTimer(hedgeDelay)
				defer stop()
			}
		case <-straggling:
			straggling = nil
			// Giving up on more shards than parity can replace would turn a slow
			// read into a failed one, so past that point waiting is the only move.
			if countFalse(opened) <= cfg.ParityShards-countTrue(r.dead[:cfg.DataShards]) {
				waiting = 0
			}
		case <-ctx.Done():
			r.abandon(waiting, opens)

			return nil, ctx.Err()
		}
	}

	// An abandoned open still lands eventually, and the stream it returns is
	// nobody's to close by then, so a drain closes it rather than leaking it.
	if late := countFalse(opened); late > 0 {
		for i, ok := range opened {
			if !ok {
				r.fail(ctx, i, nodes[i], errShardTooSlow, hedgeDelay)
			}
		}
		drainOpens(late, opens)
	}

	return r, nil
}

// abandon gives up a reader that will never be returned: the streams that did
// open are closed, the ones still opening are drained, and the working set goes
// back to the pool rather than waiting on a collection.
func (r *stripeReader) abandon(late int, opens <-chan openResult) {
	for i, rc := range r.src {
		if rc != nil {
			_ = rc.Close()
			r.src[i] = nil
		}
	}
	drainOpens(late, opens)
	r.blocks.release()
}

// drainOpens closes the streams from opens that nobody is waiting for. It runs
// in its own goroutine because those opens are what the caller gave up on.
func drainOpens(late int, opens <-chan openResult) {
	if late <= 0 {
		return
	}
	go func() {
		for range late {
			if res := <-opens; res.rc != nil {
				_ = res.rc.Close()
			}
		}
	}()
}

// openResult is one shard's stream, or the reason there is not one.
type openResult struct {
	index int
	rc    io.ReadCloser
	err   error
}

func countFalse(b []bool) int {
	return len(b) - countTrue(b)
}

func countTrue(b []bool) int {
	n := 0
	for _, v := range b {
		if v {
			n++
		}
	}

	return n
}

// spareParity counts the parity shards still available to stand in for a data
// shard: neither already lost nor already carrying one.
func (r *stripeReader) spareParity() int {
	n := 0
	for i := r.lay.dataShards; i < r.total; i++ {
		if !r.dead[i] && r.src[i] == nil {
			n++
		}
	}

	return n
}

// hedgeBudget is how many shards may be abandoned for slowness right now. One
// parity unit is always held back, because a hedge is a guess about latency
// and a genuine failure is not: spending the last one leaves a read that has
// lost nothing unable to survive losing anything.
//
// At RS(2,1) that unit is the only one, so no hedge is ever affordable there
// and a stalled shard is left to the blob client's idle guard instead. That is
// slower than a hedge and it is not a read that fails.
func (r *stripeReader) hedgeBudget() int { return r.spareParity() - 1 }

// open dials one shard from a byte offset. Only the open is bounded by a
// deadline; the body that follows is bounded by progress in the blob client's
// idle guard, because a total cap cannot tell a stalled node from a large
// shard. A shard its owner will not serve is looked for on the handoff node,
// since a write that could not reach the owner will have left it there.
func (r *stripeReader) open(ctx context.Context, index int, node config.NodeID, from int64) (io.ReadCloser, error) {
	dial := func(at config.NodeID) (io.ReadCloser, error) {
		ctx, cancel := context.WithCancel(ctx)
		opening := time.AfterFunc(shardOpenTimeout, cancel)
		req := blob.GetRequest{
			Key:           r.objectHash,
			RangeStart:    -1, // -1 for both means the whole shard
			RangeEnd:      -1,
			Index:         uint32(index), //nolint:gosec // G115: index bounded by shard count.
			Epoch:         r.place.WriteEpoch,
			PartPlacement: r.place.partPlacement,
		}
		if from > 0 {
			req.RangeStart, req.RangeEnd = from, r.lay.shardSize-1
		}
		rc, err := r.bc.Get(ctx, at, req)
		opening.Stop()
		if err != nil {
			cancel()
			return nil, err
		}

		return &cancelOnClose{ReadCloser: rc, cancel: cancel}, nil
	}

	rc, err := dial(node)
	if err == nil {
		return rc, nil
	}
	recordShardReadError(ctx, node, err)
	if r.handoff != 0 && r.handoff != node {
		held, hErr := dial(r.handoff)
		if hErr == nil {
			slog.InfoContext(ctx, "Shard served from its handoff holder",
				"owner", node, "holder", r.handoff, "index", index)

			return held, nil
		}

		// Only the owner's error classifies the failure; the holder's is text.
		return nil, fmt.Errorf("%w; handoff holder %d: %v", err, r.handoff, hErr) //nolint:errorlint // see above.
	}

	return nil, err
}

// cancelOnClose releases the context that bounded the open when the stream is
// closed, so abandoning a shard does not leak its cancel func.
type cancelOnClose struct {
	io.ReadCloser

	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()

	return err
}

func (r *stripeReader) fail(ctx context.Context, index int, node config.NodeID, err error, took time.Duration) {
	r.lastErr[index] = err
	if r.dead[index] {
		return
	}
	r.dead[index] = true
	if r.src[index] != nil {
		_ = r.src[index].Close()
		r.src[index] = nil
	}
	logShardFailure(ctx, node, index, err, took)
	r.failures = append(r.failures, shardFailure{index: index, node: node, reason: shardErrorReason(err)})
}

// blockResult is one shard's contribution to a stripe.
type blockResult struct {
	index int
	err   error
	took  time.Duration
}

// next returns the data blocks of the next stripe. It reports io.EOF once the
// object is exhausted. The returned slices are reused by the following call.
//
// The stripe is hedged on liveness, not on elapsed time. A shard that keeps
// delivering is never given up on however slowly it is going; one that opened
// and sent nothing, or that was delivering and stopped, is. Judged on elapsed
// time instead, every shard of a large object looks late and parity is fetched
// on every read of a healthy cluster.
//
// A hedged shard is abandoned, not raced. A shard stream is sequential, so
// skipping one stripe's block would leave it at the wrong offset for the next.
// It is closed and left out of the rest of this read, and parity carries the
// object from here. A node that stalls once is demoted for one object, which is
// the price of not holding the shard in order to be able to rewind it.
func (r *stripeReader) next(ctx context.Context) ([][]byte, int64, error) {
	if r.offset >= r.lay.shardSize {
		return nil, 0, io.EOF
	}
	n := min(r.lay.blockSize, r.lay.shardSize-r.offset)
	k := r.lay.dataShards
	nodes := r.place.AllNodes()
	for i := range r.stripe {
		r.stripe[i] = nil
	}

	// Parity opened for an earlier stripe is read again here rather than opened
	// again: the stream is already at the right offset, and skipping it would
	// leave the stripe short of the shard that is standing in for a lost one.
	results := make(chan blockResult, r.total)
	inflight := make([]bool, r.total)
	pending, have := 0, 0
	for i := range r.total {
		if r.src[i] == nil {
			continue
		}
		inflight[i] = true
		pending++
		r.readBlock(ctx, i, n, results)
	}
	// A shard already lost, either at open or on an earlier stripe, is covered
	// before the stripe starts rather than after waiting out a read for it.
	pending += r.openParity(ctx, n, nodes, inflight, results, k-pending)

	// As with the opens, the hedge is armed by the first block to land, so a
	// stripe that is slow everywhere is waited out rather than abandoned. It
	// then samples liveness repeatedly rather than firing once, because a shard
	// that is still delivering may stop at any point in the block.
	var probing <-chan time.Time
	probed := false

	for pending > 0 {
		select {
		case res := <-results:
			pending--
			inflight[res.index] = false
			if res.err != nil {
				r.fail(ctx, res.index, nodes[res.index], res.err, res.took)
				pending += r.openParity(ctx, n, nodes, inflight, results, k-have-pending)

				continue
			}
			r.stripe[res.index] = r.blocks.at(res.index)[:n]
			have++
			if !probed {
				probed = true
				var stop func()
				probing, stop = r.clk.NewTicker(hedgeProbeInterval)
				defer stop()
			}
		case at := <-probing:
			// Closing the stream unblocks its read, so an abandoned shard arrives
			// back through the error path and is replaced there like any other
			// loss. Only as many as parity can still replace are given up on.
			//
			// Two budgets, because a hedge and a conviction are different
			// claims: the hedge guesses a shard is slow and leaves the reserve
			// alone, the conviction has waited long enough to say it is gone.
			hedges, convictions := r.hedgeBudget(), r.spareParity()
			for i := range k {
				if !inflight[i] {
					continue
				}
				reason, since := r.progress[i].verdict(at)
				if reason == "" {
					continue
				}
				switch {
				case since >= shardConvictionWindow && convictions > 0:
				case hedges > 0:
					telemetry.RecordShardHedge(ctx, reason)
				default:
					continue
				}
				r.fail(ctx, i, nodes[i], hedgeCause(reason), since)
				hedges--
				convictions--
			}
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}

	// No parity is left and the stripe is still short. A live node can fail one
	// open or stream and answer a moment later, so the lost shards are reopened
	// while the read's retry budget lasts. A spent budget fails the stripe.
	rounds := 0
	retryable := r.place.BlockSize > 0 && !r.noRetry
	for ; retryable && r.held() < k && r.retries < shardRetries; rounds++ {
		r.retries++
		if err := r.pause(ctx, r.backoff(r.retries-1)); err != nil {
			return nil, 0, err
		}
		if err := r.retryLost(ctx, n, nodes, k, r.retries); err != nil {
			return nil, 0, err
		}
	}
	held := r.held()

	// A zero-length entry is how the encoder is told a shard is absent, and it
	// keeps the buffer's capacity so the reconstruction writes back into the
	// working set instead of allocating a block per stripe.
	missing := 0
	for i := range r.total {
		if r.stripe[i] == nil {
			r.stripe[i] = r.blocks.spare(i)
			if i < k {
				missing++
			}
		}
	}
	if missing > 0 {
		if err := r.enc.ReconstructData(r.stripe); err != nil {
			if rounds > 0 {
				r.logLost(ctx, nodes, held, k)

				return nil, 0, fmt.Errorf("reconstruct stripe at %d: %d of %d shards after %d retries: %w",
					r.offset, held, k, rounds, err)
			}

			return nil, 0, fmt.Errorf("reconstruct stripe at %d: %w", r.offset, err)
		}
		r.reconstructed = max(r.reconstructed, missing)
	}

	r.offset += n

	return r.stripe[:k], n, nil
}

// shardRetries bounds the reopen rounds of one read, over all its stripes that
// parity cannot complete. It bounds the added wait whatever the object size.
const shardRetries = 3

// shardRetryBase is the wait before the first round. Each round doubles it.
const shardRetryBase = 100 * time.Millisecond

// shardRetryDelay is the wait before a round, with jitter in [0, 1) scaling it
// by 0.8 to 1.2. The jitter spreads the reopens of reads that failed together,
// as every stream on a dropped connection does.
func shardRetryDelay(round int, jitter float64) time.Duration {
	return time.Duration(float64(shardRetryBase<<round) * (0.8 + 0.4*jitter))
}

func jitteredShardRetryDelay(round int) time.Duration {
	return shardRetryDelay(round, rand.Float64()) //nolint:gosec // G404: jitter, not a secret.
}

// held counts the blocks the stripe in hand has.
func (r *stripeReader) held() int {
	n := 0
	for _, b := range r.stripe {
		if b != nil {
			n++
		}
	}

	return n
}

// pause waits on the reader's clock, or until the request ends.
func (r *stripeReader) pause(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	fired, stop := r.clk.NewTimer(d)
	defer stop()
	select {
	case <-fired:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// retryLost reopens the shards missing from the stripe in hand at its offset,
// in index order, until the stripe holds k blocks. A shard that delivers is
// live again for the rest of the read; one that fails stays lost.
func (r *stripeReader) retryLost(ctx context.Context, n int64, nodes []config.NodeID, k, round int) error {
	for i := range r.total {
		if r.held() >= k {
			return nil
		}
		if r.stripe[i] != nil {
			continue
		}
		rc, err := r.open(ctx, i, nodes[i], r.offset)
		if err != nil {
			r.lastErr[i] = err
			slog.DebugContext(ctx, "Shard retry failed", "node", nodes[i], "index", i, "round", round, "err", err)

			continue
		}
		r.src[i], r.dead[i] = rc, false
		results := make(chan blockResult, 1)
		r.readBlock(ctx, i, n, results)
		select {
		case res := <-results:
			if res.err != nil {
				r.lastErr[i] = res.err
				slog.DebugContext(ctx, "Shard retry failed", "node", nodes[i], "index", i, "round", round, "err", res.err)
				_ = r.src[i].Close()
				r.src[i], r.dead[i] = nil, true

				continue
			}
			r.stripe[i] = r.blocks.at(i)[:n]
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return ctx.Err()
}

// logLost writes the gate log line for a stripe still short after its retries:
// each missing shard with its node and latest error. The client error carries
// none of it, since node ids do not belong in an S3 response.
func (r *stripeReader) logLost(ctx context.Context, nodes []config.NodeID, held, k int) {
	parts := make([]string, 0, r.total)
	for i, b := range r.stripe {
		if len(b) > 0 || r.lastErr[i] == nil {
			continue
		}
		parts = append(parts, fmt.Sprintf("shard %d on node %d: %s: %v",
			i, nodes[i], shardErrorReason(r.lastErr[i]), r.lastErr[i]))
	}
	slog.WarnContext(ctx, "Stripe short after shard retries", "offset", r.offset,
		"held", held, "need", k, "lost", strings.Join(parts, "; "))
}

// readBlock pulls one block from a shard, recording what it delivers as it
// arrives so the hedge can tell a slow shard from a stopped one. The stream is
// captured before the goroutine starts, so abandoning the shard closes a reader
// this call already holds rather than racing a nil.
func (r *stripeReader) readBlock(ctx context.Context, index int, n int64, out chan<- blockResult) {
	start := r.clk.Now()
	p := r.progress[index]
	p.begin(start)
	src := &trackedReader{Reader: r.src[index], p: p, clk: r.clk}
	buf := r.blocks.at(index)[:n]
	r.reading.Add(1)
	go func() {
		_, err := io.ReadFull(src, buf)
		// Dropped before the result is sent, so a caller that sees every read
		// accounted for knows nothing is still writing into the working set.
		r.reading.Add(-1)
		p.finish()
		select {
		case out <- blockResult{index: index, err: err, took: r.clk.Now().Sub(start)}:
		case <-ctx.Done():
		}
	}()
}

// openParity starts up to short parity reads for the stripe in hand. Parity is
// opened at the offset the read has reached, so a shard lost late in an object
// costs a stream from there rather than from the beginning.
func (r *stripeReader) openParity(
	ctx context.Context, n int64, nodes []config.NodeID,
	inflight []bool, results chan<- blockResult, short int,
) int {
	started := 0
	for i := r.lay.dataShards; i < r.total && started < short; i++ {
		if r.src[i] != nil || r.dead[i] {
			continue
		}
		rc, err := r.open(ctx, i, nodes[i], r.offset)
		if err != nil {
			r.fail(ctx, i, nodes[i], err, 0)

			continue
		}
		r.src[i] = rc
		inflight[i] = true
		started++
		r.readBlock(ctx, i, n, results)
	}

	return started
}

// errShardTooSlow names a shard that was still answering but had not delivered
// its block in time. It is not the same fault as a refused connection, which is
// why it is classified apart from one.
var errShardTooSlow = errors.New("shard did not deliver its block within the hedge delay")

// close releases the shard streams and reports what each of them delivered.
// The per-shard record is emitted here rather than per block, because a rate
// over one 4 MiB block says much less than a rate over the whole object.
func (r *stripeReader) close(ctx context.Context) {
	nodes := r.place.AllNodes()
	for i, rc := range r.src {
		if rc != nil {
			_ = rc.Close()
			r.src[i] = nil
		}
		r.reportShard(ctx, i, nodes[i])
	}

	// A cancelled request can leave a read still running, and it holds a slice
	// of the working set. Those buffers are given up rather than pooled: the
	// garbage collector can wait for that goroutine and the next request cannot.
	if r.reading.Load() == 0 {
		r.blocks.release()
	}
}

func (r *stripeReader) reportShard(ctx context.Context, index int, node config.NodeID) {
	p := r.progress[index]
	bytes, active := p.bytes.Load(), time.Duration(p.active.Load())
	if bytes == 0 {
		return
	}
	telemetry.RecordShardRead(ctx, telemetry.ShardRead{
		Node:    strconv.FormatUint(uint64(node), 10),
		TTFB:    time.Duration(p.ttfb.Load()),
		Bytes:   bytes,
		Active:  active,
		Stalls:  p.stalls.Load(),
		Longest: time.Duration(p.longest.Load()),
	})

	if shardBelowFloor(bytes, active) {
		slog.WarnContext(ctx, "Shard delivered below the throughput floor",
			"node", node, "index", index, "bytes", bytes,
			"rate_KiBps", bytes*int64(time.Second)/int64(active)/1024,
			"stalls", p.stalls.Load(),
			"longest_stall_ms", time.Duration(p.longest.Load()).Milliseconds())
	}
}

// pipeObject streams a whole object from an open stripe reader. It is the
// shape both whole-object callers share: read the first stripe, then drain the
// rest behind it.
func pipeObject(ctx context.Context, r *stripeReader, dst io.Writer, size int64) error {
	return pipeRange(ctx, r, dst, 0, size)
}

// pipeRange streams the object bytes in [from, to) from a reader already
// positioned at the stripe that from begins. It emits from the stripe
// boundary, so a caller wanting a range that starts inside one drops the
// lead-in itself.
func pipeRange(ctx context.Context, r *stripeReader, dst io.Writer, from, to int64) error {
	if to <= from {
		return nil
	}
	first, n, err := r.next(ctx)
	if err != nil {
		return err
	}

	return drain(ctx, r, dst, first, n, from, to)
}

// copyStream reads a byte range of a stored object as a stream. The object is
// read stripe by stripe into a pipe, so a copy holds a stripe rather than the
// object however large that object is.
//
// Both server-side copy paths use it, which is what keeps a whole-object copy
// and a ranged part copy reading the source the same way.
type copyStream struct {
	pr   *io.PipeReader
	src  *stripeReader
	done chan struct{}
}

// openCopyStream starts streaming length bytes of an object from start. A
// zero-length window needs no reader and yields EOF immediately, which is also
// the empty-object case.
func openCopyStream(
	ctx context.Context, bc BlobClient, cfg Config,
	objectHash [32]byte, place ObjectToShardNodes, handoff config.NodeID,
	size, start, length int64,
) (*copyStream, error) {
	if size == 0 || length == 0 {
		return &copyStream{pr: emptyPipe()}, nil
	}

	// Retries are off: their wait would grow with the source object, and the
	// copy client can retry the request.
	src, err := newStripeReader(ctx, bc, cfg, objectHash, place, handoff,
		withStart(start), withoutShardRetry())
	if err != nil {
		return nil, err
	}

	// The reader begins at the stripe holding start, so the window drops what
	// precedes start within that stripe rather than everything before it. The
	// bound comes from the reader's own layout to keep the two in step.
	stripeAt, _ := src.lay.stripeStart(start)
	pr, pw := io.Pipe()
	var dst io.Writer = pw
	if start > stripeAt || length < size {
		dst = &windowWriter{dst: pw, skip: start - stripeAt, limit: length}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		pw.CloseWithError(pipeRange(ctx, src, dst, stripeAt, start+length))
	}()

	return &copyStream{pr: pr, src: src, done: done}, nil
}

func (c *copyStream) Read(p []byte) (int, error) { return c.pr.Read(p) }

// close releases the pipe and waits for the pump. Closing the read end unblocks
// a pump whose consumer stopped short, and waiting for it means nothing else
// closes the stripe reader while it is still being read.
func (c *copyStream) close(ctx context.Context) {
	_ = c.pr.Close()
	if c.done != nil {
		<-c.done
	}
	if c.src != nil {
		c.src.close(ctx)
	}
}

// emptyPipe is a reader already at EOF, in the same pipe type the streaming
// path returns so the caller has one shape to handle.
func emptyPipe() *io.PipeReader {
	pr, pw := io.Pipe()
	_ = pw.Close()
	return pr
}

// windowWriter serves a byte range out of a whole-object stream: it drops the
// first skip bytes and stops after limit. A negative limit means no limit.
//
// It reports the full length as written even where it dropped bytes, so the
// caller's accounting stays in object offsets rather than emitted ones.
type windowWriter struct {
	dst   io.Writer
	skip  int64
	limit int64
}

func (w *windowWriter) Write(p []byte) (int, error) {
	full := len(p)
	if w.skip > 0 {
		drop := min(int64(len(p)), w.skip)
		p = p[drop:]
		w.skip -= drop
	}
	if w.limit >= 0 && int64(len(p)) > w.limit {
		p = p[:w.limit]
	}
	if len(p) == 0 {
		return full, nil
	}
	if _, err := w.dst.Write(p); err != nil {
		return 0, err
	}
	if w.limit >= 0 {
		w.limit -= int64(len(p))
	}

	return full, nil
}

// drain emits object bytes [from, to) from the stripe already in hand and then
// the rest, where from is the object offset that stripe begins at. Stopping at
// to rather than at the object size is what keeps a range from reading the
// whole object, and at to == size it is also what keeps the padding that
// squares the last stripe from being served.
//
// The first stripe is passed in because the caller has to read it before it can
// send a header it cannot take back.
func drain(ctx context.Context, r *stripeReader, dst io.Writer, first [][]byte, n, from, to int64) error {
	pos := from
	blocks, count := first, n
	for {
		for i := range blocks {
			if pos >= to {
				break
			}
			chunk := blocks[i][:count]
			if pos+int64(len(chunk)) > to {
				chunk = chunk[:to-pos]
			}
			if _, wErr := dst.Write(chunk); wErr != nil {
				return wErr
			}
			pos += int64(len(chunk))
		}
		if pos >= to {
			return nil
		}
		next, n, err := r.next(ctx)
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("object ended after %d of %d bytes", pos, to)
		}
		if err != nil {
			return err
		}
		blocks, count = next, n
	}
}

// shardProgress is one shard's liveness, written by the goroutine reading it
// and sampled by the stripe loop. Progress is what the hedge measures: a shard
// still delivering is never given up on, however slowly it is going.
type shardProgress struct {
	// Reset at the start of every block.
	blockStart atomic.Int64 // UnixNano
	blockBytes atomic.Int64
	lastAt     atomic.Int64 // UnixNano of the last read that returned bytes
	reading    atomic.Bool

	// Accumulated over the object, for the metric emitted when it closes.
	ttfb    atomic.Int64
	bytes   atomic.Int64
	active  atomic.Int64
	stalls  atomic.Int64
	longest atomic.Int64
}

func (p *shardProgress) begin(at time.Time) {
	p.blockStart.Store(at.UnixNano())
	p.blockBytes.Store(0)
	p.lastAt.Store(at.UnixNano())
	p.reading.Store(true)
}

func (p *shardProgress) advance(n int64, at time.Time) {
	gap := at.UnixNano() - p.lastAt.Load()
	if p.blockBytes.Load() == 0 && p.ttfb.Load() == 0 {
		p.ttfb.Store(at.UnixNano() - p.blockStart.Load())
	} else if gap > int64(shardStallWindow) {
		p.stalls.Add(1)
		if gap > p.longest.Load() {
			p.longest.Store(gap)
		}
	}
	p.blockBytes.Add(n)
	p.bytes.Add(n)
	p.lastAt.Store(at.UnixNano())
}

func (p *shardProgress) finish() {
	p.reading.Store(false)
	p.active.Add(p.lastAt.Load() - p.blockStart.Load())
}

// verdict reports why this shard should be given up on, or "" to leave it
// alone. It is the whole hedge policy: nothing here is a function of how large
// the object is or how long the read has been going.
func (p *shardProgress) verdict(at time.Time) (reason string, since time.Duration) {
	if !p.reading.Load() {
		return "", 0
	}
	if p.blockBytes.Load() == 0 {
		if idle := at.Sub(time.Unix(0, p.blockStart.Load())); idle > hedgeDelay {
			return telemetry.HedgeNoTTFB, idle
		}

		return "", 0
	}
	if idle := at.Sub(time.Unix(0, p.lastAt.Load())); idle > shardStallWindow {
		return telemetry.HedgeStall, idle
	}

	return "", 0
}

// trackedReader records bytes as they arrive rather than when the block
// completes, which is the difference between observing a shard and timing it.
type trackedReader struct {
	io.Reader

	p   *shardProgress
	clk clock
}

func (t *trackedReader) Read(p []byte) (int, error) {
	n, err := t.Reader.Read(p)
	if n > 0 {
		t.p.advance(int64(n), t.clk.Now())
	}

	return n, err
}

// hedgeCause turns a hedge reason into the error the failure log carries, so
// the log and the metric name the same thing.
func hedgeCause(reason string) error {
	if reason == telemetry.HedgeNoTTFB {
		return errShardSilent
	}

	return errShardStalled
}

var (
	errShardSilent  = errors.New("shard stream opened but delivered no bytes")
	errShardStalled = errors.New("shard stream stopped delivering")
)

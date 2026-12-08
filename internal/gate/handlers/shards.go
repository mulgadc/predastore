package handlers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/reedsolomon"
	"github.com/mulgadc/bluebottle/pkg/sigv4"
	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/blob/engine"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/chunked"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/gate/placement"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/mulgadc/predastore/internal/telemetry"
	"github.com/mulgadc/predastore/internal/transport"
)

// ObjectToShardNodes maps an object to its shard locations. The node ids are
// the record of where the shards physically went, not a cache of what the ring
// would derive today: the read path dials these, so they are what survives a
// ring whose tuning changed under them.
type ObjectToShardNodes struct {
	Size       int64
	WriteEpoch uint64
	BlockSize  int64

	// Timestamped reports whether WriteEpoch carries a time. Version 1 records
	// hold a random epoch instead, so they have no modification time and never
	// will.
	Timestamped bool

	// Digest is the object's content MD5, or nil. A record written before
	// version 3 carries none, and neither does a multipart part's: the part's
	// ETag lives in the parts table instead.
	Digest []byte

	// PartCount is how many multipart parts Digest was composed from. Zero
	// means Digest is a plain content digest rather than a composite one; it
	// is meaningless when Digest is nil.
	PartCount int

	// Attributes are what the writer said about the object, served back on
	// every read. A record before version 4 carries none.
	Attributes ObjectAttributes

	DataShardNodes   []config.NodeID
	ParityShardNodes []config.NodeID
	partPlacement    string
}

// AllNodes returns the shard nodes in shard order: data first, then parity, so
// index i in the result is the node holding shard i.
func (p ObjectToShardNodes) AllNodes() []config.NodeID {
	nodes := make([]config.NodeID, 0, len(p.DataShardNodes)+len(p.ParityShardNodes))
	nodes = append(nodes, p.DataShardNodes...)

	return append(nodes, p.ParityShardNodes...)
}

// shardWriteOutcome captures the result of writing a shard to a blob node.
type shardWriteOutcome struct {
	shardIndex   int
	poolNearFull bool // mirrors PutResponse.PoolNearFull for this shard's node.
	holding      bool // mirrors PutResponse.Holding: the prepared row is held.
	err          error
}

// writeResult is what a write left on the cluster. It carries the landed set
// rather than a count because commit, abort and the degraded signal each need
// to know which positions, not how many: committing a shard that was never
// prepared is noise, and aborting one is a request to discard something else's
// work.
type writeResult struct {
	poolNearFull bool
	landed       []bool

	// holders is where shard i actually went — its placement node, or the
	// handoff node when the owner would not take it. Commit and abort follow
	// this rather than the record, because a shard handed off is not on the
	// node the record names.
	holders []config.NodeID

	// missing names the owners whose shard landed nowhere at all, and handoff
	// the positions that landed away from home. A position is in one or the
	// other or neither, never both.
	missing []config.NodeID
	handoff []int

	// ambiguous names the positions whose node took the whole body and then
	// did not report. The shard may be prepared there or may not, so it counts
	// toward neither the floor nor the degraded signal, and the commit that
	// follows the record settles it either way.
	ambiguous []int

	// committed is how many positions commitShards found durable at the
	// write's epoch, and zero until it has run. Once it has, it rather than
	// the landings is what the degraded signal counts: a shard that landed
	// and lost its commit is as absent as one that never landed.
	committed int

	// holding counts the positions whose node confirmed a held prepared row.
	holding int

	// resent names the positions a write at or above its floor sent again
	// and landed. Their commit shares the resend's deadline, resentBy.
	resent   []int
	resentBy time.Time
}

// shardContext bounds a call to one position: a resent position keeps the
// resend's deadline, so its Commit or Abort cannot extend the request.
func (r writeResult) shardContext(ctx context.Context, index int) (context.Context, context.CancelFunc) {
	if slices.Contains(r.resent, index) {
		return context.WithDeadline(ctx, r.resentBy)
	}

	return ctx, func() {}
}

func (r writeResult) landedCount() int {
	n := 0
	for _, ok := range r.landed {
		if ok {
			n++
		}
	}

	return n
}

// degraded reports whether the write went out at less than full width. The
// object is durable either way; what is reduced is how many further losses it
// survives until repair restores the missing shards.
//
// A shard that was handed off is not missing: the stripe is complete, just not
// where the record says, and both the read path and repair look there.
func (r writeResult) degraded() bool { return r.shortBy() > 0 }

func (r writeResult) recordObjectWriteSuccess(ctx context.Context, dataShards int) {
	telemetry.RecordObjectWrite(ctx, telemetry.WriteOutcomeSuccess, "")
	if r.committed > 0 {
		telemetry.RecordObjectShardMargin(ctx, r.committed-dataShards)
	}
}

// shortBy is how many positions the write is short of full width: those not
// committed once the commits have run, and those that never landed before.
func (r writeResult) shortBy() int {
	if r.committed > 0 {
		return len(r.landed) - r.committed
	}

	return len(r.missing)
}

// fullWidth is the result of a write with no shards to place, which is an empty
// object: nothing is missing because nothing was owed, and there is nothing on
// any node to commit or abort.
func fullWidth(total int) writeResult {
	landed := make([]bool, total)
	for i := range landed {
		landed[i] = true
	}

	return writeResult{landed: landed}
}

// mapPutErr translates a shard-write error into the S3 error returned to the
// client. A pool-full shard write must surface as 507, not the generic 500
// other failures get.
//
// The body is read through the decoder as the shards are written, so a framing
// or signature failure arrives here rather than at the end of the body. Those
// are the client's fault and must not be reported as ours.
func mapPutErr(err error) *model.S3Error {
	if isCapacityWriteFailure(err) {
		return model.ErrInsufficientStorageError
	}
	if s3err, ok := model.IsS3Error(mapChunkedErr(err)); ok && !isInternal(s3err) {
		return s3err
	}
	return model.NewS3Error(model.ErrInternalError, err.Error(), 500)
}

// isInternal reports whether an S3 error is the generic server fault, which is
// mapChunkedErr's answer for anything it does not recognise.
func isInternal(err *model.S3Error) bool {
	return err.Code == model.ErrInternalError
}

// writeFailureReason classifies a failed object write into one of the bounded
// reasons the counter carries, drawing the same line mapPutErr draws for the
// client: capacity is its own outcome, everything else is one bucket.
//
// A body the client malformed is not a shard-write failure, and counting it as
// one makes the storage-failure metric fire on client errors.
func writeFailureReason(err error) string {
	switch {
	case isCapacityWriteFailure(err):
		return telemetry.WriteReasonStoreFull
	case errors.Is(err, sigv4.ErrContentSHA256Mismatch),
		errors.Is(err, chunked.ErrChunkSignature),
		errors.Is(err, chunked.ErrMalformedFraming):
		return telemetry.WriteReasonBadRequest
	default:
		return telemetry.WriteReasonShardWrite
	}
}

// A floor failure is reported as capacity only if every refusing holder was full.
var errMixedShardFailure = errors.New("capacity and other shard failures")

func isCapacityWriteFailure(err error) bool {
	return errors.Is(err, engine.ErrStoreFull) && !errors.Is(err, errMixedShardFailure)
}

// placeShards resolves where an object's shards live, in the ring order
// writeObject writes them in. Recording the placement is what makes the
// object retrievable, so the two must derive from the same object hash.
// The epoch is minted here, once, before any shard is written, and the same
// value goes to every shard and into the record. A retry mints a new one: two
// attempts must never be mistaken for one complete write.
func placeShards(ctx context.Context, ring *placement.Ring, cfg Config, objectHash [32]byte, size int64) (ObjectToShardNodes, error) {
	nodes, err := ring.Nodes(objectHash, cfg.TotalShards())
	if err != nil {
		return ObjectToShardNodes{}, err
	}

	epoch, err := cfg.Epochs.Next(ctx)
	if err != nil {
		return ObjectToShardNodes{}, err
	}

	return ObjectToShardNodes{
		Size:             size,
		WriteEpoch:       epoch,
		Timestamped:      true,
		BlockSize:        writeLayout(cfg.DataShards, size).blockSize,
		DataShardNodes:   append([]config.NodeID(nil), nodes[:cfg.DataShards]...),
		ParityShardNodes: append([]config.NodeID(nil), nodes[cfg.DataShards:]...),
	}, nil
}

// epochError answers a write that got no epoch. A failed reservation is
// SlowDown: nothing was written, and a retry can succeed.
func epochError(err error, message string) error {
	if errors.Is(err, ErrEpochUnavailable) {
		return model.NewS3Error(model.ErrSlowDown, "Please reduce your request rate.", http.StatusServiceUnavailable)
	}
	return model.NewS3Error(model.ErrInternalError, message, http.StatusInternalServerError)
}

// countingReader records how many bytes were actually read, so a body that
// stops short of its declared length can be told from a complete one once the
// stream has already been consumed.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// shardFailureReason classifies a shard failure into one of the bounded
// reasons the counters carry. The error text names a node and a key, so only
// the classification is recorded.
func shardFailureReason(err error) string {
	switch {
	case errors.Is(err, blob.ErrNotFound):
		return telemetry.ShardReasonNotFound
	case errors.Is(err, engine.ErrStoreFull):
		return telemetry.ShardReasonStoreFull
	default:
		return telemetry.ShardReasonTransport
	}
}

// recordShardOutcome counts one shard operation against one node with its
// duration, and adds an error under a bounded reason when it failed. Called
// once per shard per object, which is why the attribute sets behind it are
// cached rather than built per call.
func recordShardOutcome(ctx context.Context, op string, node config.NodeID, start time.Time, err error) {
	outcome := telemetry.OutcomeSuccess
	if err != nil {
		outcome = telemetry.OutcomeError
	}
	telemetry.RecordShardOp(ctx, op, outcome, uint64(node), time.Since(start).Seconds())
	if err != nil {
		telemetry.RecordShardError(ctx, op, shardFailureReason(err), uint64(node))
	}
}

// writeSingleShard streams the body to one node without staging it. The blob
// client reads at most size bytes, so an over-long body is truncated rather
// than overrunning the shard; a short one is caught here, because placement
// records size and a short value would read back as a corrupt object.
func writeSingleShard(
	ctx context.Context, bc BlobClient, node config.NodeID, body io.Reader, size int64,
	objectHash [32]byte, epoch uint64, partPlacement string,
) (_ writeResult, err error) {
	start := time.Now()
	defer func() { recordShardOutcome(ctx, telemetry.ShardOpWrite, node, start, err) }()

	counted := &countingReader{r: body}

	resp, err := bc.Put(ctx, node, blob.PutRequest{Key: objectHash, Size: size, Index: 0, Epoch: epoch, PartPlacement: partPlacement, ObjectPlacement: partPlacement == ""}, counted)
	if err != nil {
		return writeResult{landed: []bool{false}, missing: []config.NodeID{node}}, err
	}
	holders := []config.NodeID{node}
	if counted.n != size {
		return writeResult{landed: []bool{true}, holders: holders},
			fmt.Errorf("body delivered %d bytes, declared %d", counted.n, size)
	}

	return writeResult{poolNearFull: resp.PoolNearFull, landed: []bool{true}, holders: holders}, nil
}

// writeObject splits body into RS shards and sends each to the appropriate
// node. size is what the caller declared the body to be: the splitter needs it
// up front, and it is what placement records, so a body that does not deliver
// exactly that many bytes is an error rather than a short object.
// poolNearFull is set if any shard's target node reported pressure.
func writeObject(ctx context.Context, bc BlobClient, cfg Config, ring *placement.Ring, body io.Reader, size int64, objectHash [32]byte, place ObjectToShardNodes) (writeResult, error) {
	// An empty object has no shard to write: the blob protocol rejects a
	// zero-length value, and recorded placement is enough to serve the GET.
	if size == 0 {
		return fullWidth(cfg.TotalShards()), nil
	}

	// The nodes come from the placement that will be published, not from a
	// second ring lookup: the record is what the read path dials, so a write
	// that derived its own list could put shards where nothing looks for them.
	shardNodes := place.AllNodes()
	epoch := place.WriteEpoch

	// RS(1,0) is the whole object on one node: nothing to split and no parity
	// to encode. Streaming it straight through is what keeps a single-node
	// write off the heap, so it is its own path rather than a degenerate split.
	if cfg.DataShards == 1 && cfg.ParityShards == 0 {
		return writeSingleShard(ctx, bc, shardNodes[0], body, size, objectHash, epoch, place.partPlacement)
	}

	return streamShards(ctx, bc, cfg, objectHash, epoch, shardNodes, body, place.partPlacement,
		newLayout(cfg.DataShards, size, place.BlockSize), size,
		handoffNode(ring, cfg, objectHash))
}

// streamBlockSize is how much of each shard the gate holds at once. The whole
// working set is TotalShards blocks of it, so it sets the memory a write costs
// and nothing else does: the object itself is never resident.
//
// 4 MiB matches the encoder's own streaming block, which is where the
// throughput of the underlying Encode was tuned.
const streamBlockSize = 4 << 20

// zeroPadding supplies the tail of the last stripe. Reed-Solomon needs every
// shard the same length and an object rarely divides evenly into k of them, so
// the shortfall is zeros the reader never asks for: placement records the real
// size, and the read path stops there.
type zeroPadding struct{}

func (zeroPadding) Read(p []byte) (int, error) {
	clear(p)

	return len(p), nil
}

// streamShards encodes the body a stripe at a time and carries each shard to
// its node as it is produced, so the gate holds TotalShards blocks rather than
// the object.
//
// A shard whose node stops taking bytes does not fail the write. Its stream is
// abandoned and the loop keeps going, which leaves that position undurable and
// nothing else disturbed — the same missing shard degraded writes, handoff and
// repair already deal with. Failing the encode instead is what the buffered
// version had to avoid by holding every shard whole.
func streamShards(
	ctx context.Context, bc BlobClient, cfg Config,
	objectHash [32]byte, epoch uint64, shardNodes []config.NodeID,
	body io.Reader, partPlacement string, lay layout, size int64, handoff config.NodeID,
) (writeResult, error) {
	total := cfg.TotalShards()
	streams := make([]*shardStream, total)
	for i := range total {
		streams[i] = startShardStream(ctx, bc, objectHash, epoch, i, shardNodes[i], lay.shardSize, partPlacement)
	}
	blocks, done := putWorkingSet(ctx, total, lay.blockSize)
	defer done()
	result, err := pumpStripes(ctx, bc, cfg, objectHash, epoch, streams, blocks, body, partPlacement, lay, size, handoff, nil)
	if err != nil {
		return result, err
	}
	if lay.blockSize < lay.shardSize {
		done()

		return collectStreams(ctx, cfg, streams, result)
	}

	// One stripe: every shard is still whole in the blocks, so a shard that
	// landed nowhere can be sent again without the client body.
	result, shardErr := gatherStreams(ctx, streams, result)
	result, shardErr, err = resendShards(ctx, bc, cfg, objectHash, epoch, partPlacement, streams, blocks, lay.shardSize, result, shardErr)
	if err != nil {
		return result, err
	}

	return result, shardFloorError(cfg, result, shardErr)
}

// putWorkingSet takes the blocks a write encodes into and counts them as the
// gate's in-flight write memory until done is first called.
func putWorkingSet(ctx context.Context, total int, blockSize int64) (blocks *blockSet, done func()) {
	leave := telemetry.EnterGateInflight(ctx, telemetry.GateOpPut, int64(total)*blockSize)
	blocks = newBlockSet(total, blockSize)

	return blocks, sync.OnceFunc(func() {
		blocks.release()
		leave()
	})
}

// resendShards sends again, at most shardRetries rounds, every shard of a
// one-stripe write that landed nowhere, while the write is short of its floor.
// The second error is the end of the request, which stops the retries.
func resendShards(
	ctx context.Context, bc BlobClient, cfg Config, objectHash [32]byte, epoch uint64, partPlacement string,
	streams []*shardStream, blocks *blockSet, shardSize int64, result writeResult, shardErr error,
) (writeResult, error, error) {
	// A full node is not transient, so its answer stays immediate.
	if errors.Is(shardErr, engine.ErrStoreFull) || ctx.Err() != nil {
		return result, shardErr, nil
	}
	if result.landedCount() >= cfg.MinShards() {
		err := resendClosed(ctx, bc, cfg, objectHash, epoch, partPlacement, streams, blocks, shardSize, &result)

		return result, shardErr, err
	}
	stripe := heldStripe(blocks, len(streams), shardSize)
	backoff := cfg.retryBackoff()
	var latest []error
	rounds := 0
	for ; rounds < shardRetries && result.landedCount() < cfg.MinShards(); rounds++ {
		if err := waitFor(ctx, backoff(rounds)); err != nil {
			return result, shardErr, err
		}
		pending := unlanded(result, func(int) bool { return true })
		latest = resendRound(ctx, bc, objectHash, epoch, partPlacement, streams, stripe, pending, &result, rounds+1)
		if err := ctx.Err(); err != nil {
			return result, shardErr, err
		}
		if len(latest) == 0 || errors.Is(errors.Join(latest...), engine.ErrStoreFull) {
			rounds++

			break
		}
	}
	if landed := result.landedCount(); landed < cfg.MinShards() {
		// The client error keeps the first pass only; node errors stay in the log.
		slog.WarnContext(ctx, "Shard write still short after retries", "landed", landed,
			"need", cfg.MinShards(), "rounds", rounds, "err", errors.Join(latest...))
		shardErr = fmt.Errorf("%w; still short after %d retries", shardErr, rounds)
	}

	return result, shardErr, nil
}

// shortWriteResendTimeout bounds the Put and the Commit of a shard that
// resendClosed sends again, so the write waits a fixed time at most.
const shortWriteResendTimeout = 2 * time.Second

// resendClosed sends once more each shard of a write at or above its floor
// whose connection closed: its node was slow or evicted, not found down. A
// shard that misses the deadline stays missing and the write is degraded.
func resendClosed(
	ctx context.Context, bc BlobClient, cfg Config, objectHash [32]byte, epoch uint64, partPlacement string,
	streams []*shardStream, blocks *blockSet, shardSize int64, result *writeResult,
) error {
	pending := unlanded(*result, func(i int) bool { return errors.Is(streams[i].err, transport.ErrConnClosed) })
	if len(pending) == 0 {
		return nil
	}
	if err := waitFor(ctx, cfg.retryBackoff()(0)); err != nil {
		return err
	}
	bound := cfg.shortWriteResendTimeout
	if bound <= 0 {
		bound = shortWriteResendTimeout
	}
	result.resentBy = time.Now().Add(bound)
	rctx, cancel := context.WithDeadline(ctx, result.resentBy)
	defer cancel()
	before := slices.Clone(result.landed)
	errs := resendRound(rctx, bc, objectHash, epoch, partPlacement, streams,
		heldStripe(blocks, len(streams), shardSize), pending, result, 1)
	for _, i := range pending {
		if result.landed[i] && !before[i] {
			result.resent = append(result.resent, i)
		}
	}
	if landed := result.landedCount(); landed < cfg.TotalShards() {
		slog.WarnContext(ctx, "Shard write still short after a resend", "sent", len(pending),
			"landed", landed, "total", cfg.TotalShards(), "err", errors.Join(errs...))
	}

	return ctx.Err()
}

// unlanded lists the positions that landed nowhere, are not ambiguous, and that keep accepts.
func unlanded(result writeResult, keep func(int) bool) []int {
	var pending []int
	for i, landed := range result.landed {
		if !landed && !slices.Contains(result.ambiguous, i) && keep(i) {
			pending = append(pending, i)
		}
	}

	return pending
}

// heldStripe is the whole stripe of a one-stripe write, read from its blocks.
func heldStripe(blocks *blockSet, total int, shardSize int64) [][]byte {
	stripe := make([][]byte, total)
	for i := range stripe {
		stripe[i] = blocks.at(i)[:shardSize]
	}

	return stripe
}

// retryBackoff is the wait before a retry round: the test seam, or the jittered default.
func (c Config) retryBackoff() func(int) time.Duration {
	if c.shardRetryBackoff != nil {
		return c.shardRetryBackoff
	}

	return jitteredShardRetryDelay
}

// resendRound sends every pending position, concurrently, to the node its
// shard last went to. A node that took the body and gave no answer is
// ambiguous, as on the first pass: it is not sent again, and commit or abort settles it.
func resendRound(
	ctx context.Context, bc BlobClient, objectHash [32]byte, epoch uint64, partPlacement string,
	streams []*shardStream, stripe [][]byte, pending []int, result *writeResult, round int,
) []error {
	type outcome struct {
		index int
		node  config.NodeID
		resp  *blob.PutResponse
		err   error
	}
	outcomes := make([]outcome, len(pending))
	var wg sync.WaitGroup
	for j, i := range pending {
		node := streams[i].holder
		if streams[i].retryTo != 0 {
			node = streams[i].retryTo
		}
		wg.Go(func() {
			resp, err := bc.Put(ctx, node, blob.PutRequest{
				Key:             objectHash,
				Size:            int64(len(stripe[i])),
				Index:           uint32(i), //nolint:gosec // G115: index bounded by the shard count.
				Epoch:           epoch,
				PartPlacement:   partPlacement,
				ObjectPlacement: partPlacement == "",
			}, bytes.NewReader(stripe[i]))
			outcomes[j] = outcome{index: i, node: node, resp: resp, err: err}
		})
	}
	wg.Wait()

	var errs []error
	for _, o := range outcomes {
		owner := streams[o.index].owner
		if o.err != nil {
			errs = append(errs, o.err)
			slog.DebugContext(ctx, "Shard write retry failed", "node", o.node, "index", o.index, "round", round, "err", o.err)
			if errors.Is(o.err, blob.ErrCommitUnknown) {
				result.ambiguous = append(result.ambiguous, o.index)
				result.holders[o.index] = o.node
				result.missing = deleteFirst(result.missing, owner)
			}

			continue
		}
		result.landed[o.index] = true
		result.holders[o.index] = o.node
		result.missing = deleteFirst(result.missing, owner)
		if o.node != owner {
			result.handoff = append(result.handoff, o.index)
			slices.Sort(result.handoff)
		}
		result.poolNearFull = result.poolNearFull || o.resp.PoolNearFull
		slog.InfoContext(ctx, "Shard write retried and landed", "node", o.node, "index", o.index,
			"round", round, "epoch", fmt.Sprintf("%016x", epoch))
	}

	return errs
}

func deleteFirst(nodes []config.NodeID, node config.NodeID) []config.NodeID {
	if at := slices.Index(nodes, node); at >= 0 {
		return slices.Delete(nodes, at, at+1)
	}

	return nodes
}

// waitFor waits d, or until the request ends.
func waitFor(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	fired, stop := wallClock{}.NewTimer(d)
	defer stop()
	select {
	case <-fired:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pumpStripes encodes the body a stripe at a time into streams that are
// already open. The first block re-aims every refused position, and every
// position in refused, at the handoff node.
func pumpStripes(
	ctx context.Context, bc BlobClient, cfg Config,
	objectHash [32]byte, epoch uint64, streams []*shardStream, blocks *blockSet,
	body io.Reader, partPlacement string, lay layout, size int64, handoff config.NodeID, refusedAtStart []int,
) (writeResult, error) {
	total := cfg.TotalShards()
	shardSize, blockSize := lay.shardSize, lay.blockSize

	enc, err := reedsolomon.New(cfg.DataShards, cfg.ParityShards)
	if err != nil {
		closeStreams(streams)
		return writeResult{landed: make([]bool, total)}, err
	}

	// The pipes the stripe is handed to are unbuffered, so a write returns only
	// once its bytes have been read out of the block and the next stripe may
	// overwrite it.
	stripe := make([][]byte, total)

	// The body is padded so a short last stripe still encodes, and counted so a
	// body that does not deliver what it declared is an error rather than an
	// object with zeros on the end.
	counted := &countingReader{r: body}
	padded := io.MultiReader(counted, zeroPadding{})

	result := writeResult{landed: make([]bool, total), holders: make([]config.NodeID, total)}
	for offset := int64(0); offset < shardSize; offset += blockSize {
		n := min(blockSize, shardSize-offset)
		for i := range cfg.DataShards {
			stripe[i] = blocks.at(i)[:n]
			if _, readErr := io.ReadFull(padded, stripe[i]); readErr != nil {
				closeStreams(streams)
				return result, fmt.Errorf("read object body: %w", readErr)
			}
		}
		for i := cfg.DataShards; i < total; i++ {
			stripe[i] = blocks.at(i)[:n]
		}
		if encErr := enc.Encode(stripe); encErr != nil {
			closeStreams(streams)
			return result, fmt.Errorf("encode parity: %w", encErr)
		}

		refused := writeStripe(streams, stripe)
		if offset == 0 {
			if len(refusedAtStart) > 0 {
				refused = append(refused, refusedAtStart...)
				slices.Sort(refused)
			}
			handOff(ctx, bc, objectHash, epoch, streams, stripe, refused, handoff, shardSize, partPlacement)
		}
	}

	if counted.n != size {
		closeStreams(streams)

		return result, fmt.Errorf("body delivered %d bytes, declared %d", counted.n, size)
	}

	return result, nil
}

// shardStream carries one shard to one node while the encoder is still
// producing the rest of it. The pipe is unbuffered, so a write to it is a
// write onto the wire, and the shards advance together rather than one
// completing before the next begins.
type shardStream struct {
	index  int
	owner  config.NodeID
	holder config.NodeID
	pw     *io.PipeWriter
	done   chan shardWriteOutcome
	failed bool

	// retryTo, when set, is the handoff node that took this shard's first
	// block after its owner refused it, and then failed.
	retryTo config.NodeID

	// err is the latest failure from the node a resend would go to.
	err error
}

func startShardStream(
	ctx context.Context, bc BlobClient, objectHash [32]byte, epoch uint64,
	index int, node config.NodeID, shardSize int64, partPlacement string,
) *shardStream {
	pr, pw := io.Pipe()
	s := &shardStream{
		index: index, owner: node, holder: node,
		pw: pw, done: make(chan shardWriteOutcome, 1),
	}

	go func() {
		resp, err := bc.Put(ctx, node, blob.PutRequest{
			Key:             objectHash,
			Size:            shardSize,
			Index:           uint32(index), //nolint:gosec // G115: index bounded by the shard count.
			Epoch:           epoch,
			PartPlacement:   partPlacement,
			ObjectPlacement: partPlacement == "",
		}, pr)
		// Closing the read side is what releases a producer still writing into
		// a stream whose node has gone: io.Pipe has no buffer and does not
		// observe ctx, so without this the whole write hangs on one dead node.
		_ = pr.CloseWithError(io.ErrClosedPipe)

		if err != nil {
			s.done <- shardWriteOutcome{shardIndex: index, err: err}

			return
		}
		s.done <- shardWriteOutcome{shardIndex: index, poolNearFull: resp.PoolNearFull}
	}()

	return s
}

// write sends one block, reporting whether the stream is still alive. A stream
// that has already failed is a no-op rather than an error: the position is
// recorded once, and the encode carries on for the shards that remain.
func (s *shardStream) write(p []byte) bool {
	if s.failed {
		return false
	}
	if _, err := s.pw.Write(p); err != nil {
		s.failed = true
		_ = s.pw.CloseWithError(err)

		return false
	}

	return true
}

func (s *shardStream) abandon() {
	if !s.failed {
		s.failed = true
		_ = s.pw.CloseWithError(io.ErrClosedPipe)
	}
}

// writeStripe sends one block of every shard at once and names the positions
// whose node would not take it. Concurrently, because each write blocks until
// its node reads: in sequence, the slowest node would set the rate for all of
// them and the shards would no longer advance together.
func writeStripe(streams []*shardStream, stripe [][]byte) []int {
	var (
		mu      sync.Mutex
		refused []int
		wg      sync.WaitGroup
	)
	for i, s := range streams {
		if s.failed {
			continue
		}
		wg.Go(func() {
			if s.write(stripe[i]) {
				return
			}
			mu.Lock()
			refused = append(refused, i)
			mu.Unlock()
		})
	}
	wg.Wait()

	// Sorted so the handoff list and the log are in shard order rather than in
	// whichever order the concurrent writes happened to fail.
	slices.Sort(refused)

	return refused
}

// handOff restarts the shards their owner refused against the one node off the
// end of the stripe.
//
// It is only ever called for the first block, and that is the whole of what
// makes it possible: nothing is buffered, so a shard can only be re-aimed
// while none of it has been sent yet. A node that stops taking bytes part way
// through leaves that position missing, for repair to restore — which is the
// case handoff used to cover and now does not.
func handOff(
	ctx context.Context, bc BlobClient, objectHash [32]byte, epoch uint64,
	streams []*shardStream, stripe [][]byte, refused []int,
	handoff config.NodeID, shardSize int64, partPlacement string,
) {
	if handoff == 0 {
		return
	}
	for _, i := range refused {
		if streams[i].owner == handoff {
			continue
		}
		alt := startShardStream(ctx, bc, objectHash, epoch, i, handoff, shardSize, partPlacement)
		alt.owner = streams[i].owner
		if !alt.write(stripe[i]) {
			outcome := <-alt.done
			logShardWriteFailure(ctx, handoff, i, io.ErrClosedPipe)
			streams[i].retryTo = handoff
			streams[i].err = outcome.err

			continue
		}

		// The refused stream is already closed, so its outcome is waiting and
		// has to be taken or the goroutine holding it never retires.
		<-streams[i].done
		streams[i] = alt
		slog.InfoContext(ctx, "Shard handed off; its owner would not take it",
			"owner", alt.owner, "holder", handoff, "index", i,
			"epoch", fmt.Sprintf("%016x", epoch))
	}
}

// closeStreams abandons every stream and waits for its put to retire, so a
// write that gives up leaves no goroutine holding a pipe.
func closeStreams(streams []*shardStream) {
	for _, s := range streams {
		s.abandon()
		<-s.done
	}
}

// collectStreams closes the live streams, waits for every put to report, and
// assembles what the write left on the cluster.
func collectStreams(ctx context.Context, cfg Config, streams []*shardStream, result writeResult) (writeResult, error) {
	result, shardErr := gatherStreams(ctx, streams, result)

	return result, shardFloorError(cfg, result, shardErr)
}

// shardFloorError refuses a write with fewer than MinShards positions landed.
func shardFloorError(cfg Config, result writeResult, shardErr error) error {
	if landed := result.landedCount(); landed < cfg.MinShards() {
		return fmt.Errorf("%w: %d of %d shards durable, nodes %v unreachable: %w",
			errShardWriteFloor, landed, cfg.MinShards(), result.missing, shardErr)
	}

	return nil
}

// gatherStreams closes the live streams, waits for every put to report, and
// records each position's outcome. It answers every shard error joined, marked
// mixed when only some of them are capacity failures.
func gatherStreams(ctx context.Context, streams []*shardStream, result writeResult) (writeResult, error) {
	for _, s := range streams {
		if !s.failed {
			_ = s.pw.Close()
		}
	}

	var failures []error
	capacityFailures := 0
	for i, s := range streams {
		result.holders[i] = s.holder
		outcome := <-s.done
		if s.retryTo == 0 {
			s.err = outcome.err
		}
		if outcome.err != nil {
			failures = append(failures, outcome.err)
			if errors.Is(outcome.err, engine.ErrStoreFull) {
				capacityFailures++
			}
			logShardWriteFailure(ctx, s.holder, i, outcome.err)
			// The holder took the body and went quiet. Leave it named in the
			// record so a read finds the shard if it is there, and let the
			// commit phase decide; a refusal we never received is not one.
			if errors.Is(outcome.err, blob.ErrCommitUnknown) {
				result.ambiguous = append(result.ambiguous, i)

				continue
			}
			result.holders[i] = s.owner
			result.missing = append(result.missing, s.owner)

			continue
		}
		result.landed[i] = true
		if s.holder != s.owner {
			result.handoff = append(result.handoff, i)
		}
		if outcome.poolNearFull {
			result.poolNearFull = true
		}
		if outcome.holding {
			result.holding++
		}
	}

	if capacityFailures > 0 && capacityFailures < len(failures) {
		failures = append(failures, errMixedShardFailure)
	}
	return result, errors.Join(failures...)
}

// handoffNode is the node one step off the end of the stripe on the ring: where
// a shard goes when its owner will not take it. It is derived and never
// recorded, which is what lets the read path and repair find it later without a
// hint to store. Zero means there is none — handoff is off, or the cluster has
// no node to spare.
func handoffNode(ring *placement.Ring, cfg Config, objectHash [32]byte) config.NodeID {
	if !cfg.HintedHandoff || ring == nil {
		return 0
	}
	nodes, err := ring.Nodes(objectHash, cfg.TotalShards()+1)
	if err != nil || len(nodes) <= cfg.TotalShards() {
		return 0
	}

	return nodes[cfg.TotalShards()]
}

// errShardWriteFloor reports a write that could not place enough shards to be
// acknowledged, as distinct from one that placed enough but not all.
var errShardWriteFloor = errors.New("too few shards durable")

// logShardWriteFailure reports one shard a write could not place, sampled per
// node and reason for the same reason a read failure is: a node down makes
// every write degraded, so an unsampled line floods exactly when the logs are
// being read.
func logShardWriteFailure(ctx context.Context, node config.NodeID, index int, err error) {
	reason := shardErrorReason(err)
	telemetry.RecordShardError(ctx, "write", reason, uint64(node))
	if !shardLogSampler.allow(node, reason) {
		return
	}
	slog.WarnContext(ctx, "Shard write failed; the stripe is short one holder",
		"node", node, "index", index, "reason", reason, "err", err)
}

// errCommitFloor reports a write whose shards landed but too few of them
// committed for the object to be read back. Nothing may publish it.
var errCommitFloor = errors.New("too few shards committed")

// commitShards publishes every prepared shard before the placement record
// naming the epoch lands, and fails unless at least floor of them are durable
// at that epoch. A write with no shards, an empty object, has no floor.
//
// A shard is durable when its commit answered without error: published, or
// overtaken by a newer generation the node holds behind it. Being overtaken
// is last-write-wins, not a failure: the loser's generation is retained and
// still answers a record that names it, so it is counted, and reported so it
// can be logged rather than acted on.
func commitShards(
	ctx context.Context, bc BlobClient, objectHash [32]byte, place ObjectToShardNodes, written *writeResult, floor int,
) (superseded int, err error) {
	var lost, durable atomic.Int64
	forEachShard(*written, func(index int, node config.NodeID) {
		cctx, cancel := written.shardContext(ctx, index)
		defer cancel()
		overtaken, err := bc.Commit(cctx, node, blob.CommitRequest{
			Key:   objectHash,
			Index: uint32(index), //nolint:gosec // G115: index bounded by DataShards + ParityShards (small uint).
			Epoch: place.WriteEpoch,
		})
		if err == nil {
			durable.Add(1)
		}
		if overtaken {
			lost.Add(1)
		}
		if slices.Contains(written.ambiguous, index) {
			// This commit is the answer the put never gave. Say which way it
			// went: a node whose writes all land but never report in time is
			// invisible otherwise, and that is the whole defect.
			logAmbiguousResolution(ctx, node, index, place.WriteEpoch, overtaken, err)
			return
		}
		if err != nil {
			slog.WarnContext(ctx, "Shard commit failed",
				"node", node, "index", index,
				"epoch", fmt.Sprintf("%016x", place.WriteEpoch), "err", err)
		}
	})
	if len(written.holders) == 0 {
		return int(lost.Load()), nil
	}
	written.committed = int(durable.Load())
	if n := written.committed; n < floor {
		return int(lost.Load()), fmt.Errorf("%w: %d of %d needed at epoch %016x",
			errCommitFloor, n, floor, place.WriteEpoch)
	}
	return int(lost.Load()), nil
}

// failBelowCommitFloor answers a write that committed too few shards, before
// any metadata names it, and discards what is still prepared. A shard that did
// commit stays live under an epoch no record names, which costs its disk and
// nothing a reader can see.
func failBelowCommitFloor(
	ctx context.Context, w http.ResponseWriter, r *http.Request, bc BlobClient,
	objectHash [32]byte, place ObjectToShardNodes, written writeResult, err error,
) {
	slog.ErrorContext(ctx, "Write refused: too few shards committed to read it back", "error", err)
	telemetry.RecordObjectWrite(ctx, telemetry.WriteOutcomeFailed, telemetry.WriteReasonShardWrite)
	abortShards(ctx, bc, objectHash, place, written)
	HandleError(w, r, model.NewS3Error(model.ErrInternalError, err.Error(), 500))
}

// logAmbiguousResolution reports what became of a shard whose put was
// abandoned. Prepared means the node was only slow and the stripe is at full
// width after all; not prepared means the shard really is absent and repair
// owns it. Overtaken means it did land and a newer generation has since won
// the position, which is last-write-wins and not this write's problem.
func logAmbiguousResolution(
	ctx context.Context, node config.NodeID, index int, epoch uint64, overtaken bool, err error,
) {
	switch {
	case err != nil && errors.Is(err, blob.ErrNotPrepared):
		slog.WarnContext(ctx, "Shard was not prepared; the put that was abandoned did not land",
			"node", node, "index", index, "epoch", fmt.Sprintf("%016x", epoch))
	case err != nil:
		slog.WarnContext(ctx, "Shard commit failed after an abandoned put; a read will complete it",
			"node", node, "index", index, "epoch", fmt.Sprintf("%016x", epoch), "err", err)
	case overtaken:
		telemetry.RecordShardError(ctx, telemetry.ShardOpWrite, telemetry.ShardReasonSlowCommit, uint64(node))
		slog.InfoContext(ctx, "Shard was prepared after its put was abandoned, then overtaken",
			"node", node, "index", index, "epoch", fmt.Sprintf("%016x", epoch))
	default:
		telemetry.RecordShardError(ctx, telemetry.ShardOpWrite, telemetry.ShardReasonSlowCommit, uint64(node))
		slog.InfoContext(ctx, "Shard was prepared after its put was abandoned; committed at full width",
			"node", node, "index", index, "epoch", fmt.Sprintf("%016x", epoch))
	}
}

// abortShards discards shards prepared for a write that will not be published,
// releasing their space now rather than leaving the nodes to age them out.
// Nothing references them either way, so a failure is logged and not returned.
func abortShards(ctx context.Context, bc BlobClient, objectHash [32]byte, place ObjectToShardNodes, written writeResult) {
	forEachShard(written, func(index int, node config.NodeID) {
		actx, cancel := written.shardContext(ctx, index)
		defer cancel()
		err := bc.Abort(actx, node, blob.CommitRequest{
			Key:   objectHash,
			Index: uint32(index), //nolint:gosec // G115: index bounded by DataShards + ParityShards (small uint).
			Epoch: place.WriteEpoch,
		})
		if err != nil {
			slog.WarnContext(ctx, "Shard abort failed; the node will age the prepared extent out",
				"node", node, "index", index,
				"epoch", fmt.Sprintf("%016x", place.WriteEpoch), "err", err)
		}
	})
}

// forEachShard runs fn concurrently against every shard position that landed,
// at the node it actually landed on, and waits.
//
// A position whose put never succeeded has nothing prepared anywhere, so
// committing it would be told so and aborting it would ask a node to discard
// whatever generation it does hold. A position that was handed off is prepared
// on the holder and nowhere else, so both have to be addressed there.
// An ambiguous position is visited alongside the landed ones: committing it
// publishes a shard that did prepare, and answers ErrNotPrepared for one that
// did not, which is how a put nobody reported on is settled at no cost.
func forEachShard(written writeResult, fn func(index int, node config.NodeID)) {
	var wg sync.WaitGroup
	for i, node := range written.holders {
		if i < len(written.landed) && !written.landed[i] && !slices.Contains(written.ambiguous, i) {
			continue
		}
		wg.Go(func() { fn(i, node) })
	}
	wg.Wait()
}

// loadPlacement retrieves shard location metadata for an object.
func loadPlacement(ctx context.Context, mc MetaClient, ring *placement.Ring, cfg Config, bucket string, object string) (ObjectToShardNodes, int64, error) {
	return loadPlacementByHash(ctx, mc, ring, cfg, model.ObjectHash(bucket, object))
}

// loadPlacementByHash retrieves shard location metadata for a named shard set.
// A version is addressed by a hash of its own, so the caller that resolved it
// passes the hash rather than having it recomputed from the key.
func loadPlacementByHash(ctx context.Context, mc MetaClient, ring *placement.Ring, cfg Config, objectHash [32]byte) (ObjectToShardNodes, int64, error) {
	shardNodes, err := ring.Nodes(objectHash, cfg.TotalShards())
	if err != nil {
		return ObjectToShardNodes{}, 0, err
	}

	data, err := metaGet(ctx, mc, model.TableObjects, string(objectHash[:]))
	if err != nil {
		return ObjectToShardNodes{}, 0, err
	}

	objectToShardNodes, err := DecodePlacement(data)
	if err != nil {
		return ObjectToShardNodes{}, 0, err
	}

	if len(shardNodes) != (len(objectToShardNodes.DataShardNodes) + len(objectToShardNodes.ParityShardNodes)) {
		return ObjectToShardNodes{}, 0, errShardCountMismatch
	}

	return objectToShardNodes, objectToShardNodes.Size, nil
}

// errShardCountMismatch is a placement record naming a different number of
// shards than the ring places for its object: corrupt state, not a missing key.
var errShardCountMismatch = errors.New("number of shards does not match number of hash ring shards")

// placementReadError answers a failed placement read. Only an absent record is
// NoSuchKey; anything else is a fault in the gate or its state, so it is logged
// here and the client gets a bare InternalError rather than a false 404.
func placementReadError(ctx context.Context, bucket, key string, err error) error {
	if errors.Is(err, meta.ErrNotFound) {
		return model.ErrNoSuchKeyError.WithResource(key)
	}
	slog.ErrorContext(ctx, "Placement read failed", "bucket", bucket, "key", key, "error", err)
	return model.ErrInternalErrorError
}

// recordShardReadError counts a failed shard read under a bounded reason. The
// error text names a node and a key, so only the classification is recorded:
// a node that answered without the shard, or anything else.
func recordShardReadError(ctx context.Context, node config.NodeID, err error) {
	telemetry.RecordShardError(ctx, "read", shardErrorReason(err), uint64(node))
}

// shardErrorReason classifies a failed shard read into one of the bounded
// metric reasons. stale_epoch is the one worth separating: absent and
// transport say a node is down, which is visible everywhere else, while a
// stale epoch is a node that is up, answering and wrong.
func shardErrorReason(err error) string {
	switch {
	case errors.Is(err, engine.ErrStoreFull):
		return telemetry.ShardReasonStoreFull
	case errors.Is(err, blob.ErrEpochMismatch):
		return telemetry.ShardReasonStaleEpoch
	case errors.Is(err, blob.ErrNotFound):
		return telemetry.ShardReasonNotFound
	case errors.Is(err, blob.ErrCommitUnknown):
		return telemetry.ShardReasonCommitUnknown
	default:
		return telemetry.ShardReasonTransport
	}
}

// shardFailure records one shard the read could not use, and why. It is what
// makes a degraded read say which node was at fault rather than only that one
// was.
type shardFailure struct {
	index  int
	node   config.NodeID
	reason string
}

// logShardFailure reports one unusable shard, sampled per node and reason. A
// node stale for the whole keyspace makes every read degraded, so an unsampled
// line is a flood at exactly the moment the logs are being read; the counter in
// recordShardReadError is the unbounded-safe record of volume.
func logShardFailure(ctx context.Context, node config.NodeID, index int, err error, took time.Duration) {
	reason := shardErrorReason(err)
	if !shardLogSampler.allow(node, reason) {
		return
	}
	slog.InfoContext(ctx, "Shard unusable, falling back to parity",
		"node", node, "index", index, "reason", reason, "err", err,
		"duration_ms", took.Milliseconds())
}

// shardLogSampler admits one line per (node, reason) per second.
var shardLogSampler = &sampler{interval: time.Second, last: map[string]time.Time{}}

type sampler struct {
	interval time.Duration
	mu       sync.Mutex
	last     map[string]time.Time
}

func (s *sampler) allow(node config.NodeID, reason string) bool {
	key := fmt.Sprintf("%d/%s", node, reason)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	if at, ok := s.last[key]; ok && now.Sub(at) < s.interval {
		return false
	}
	s.last[key] = now

	return true
}

// reportDegradedRead records a read that had to be reconstructed. The read
// itself succeeded and returned the correct bytes: a degraded stripe is ours to
// fix and never a reason to fail a client's request.
func reportDegradedRead(ctx context.Context, bucket, key string, failures []shardFailure, reconstructed int, took time.Duration) {
	if len(failures) == 0 {
		return
	}

	reasons := make([]string, 0, len(failures))
	nodes := make([]config.NodeID, 0, len(failures))
	for _, f := range failures {
		if !slices.Contains(reasons, f.reason) {
			reasons = append(reasons, f.reason)
		}
		if !slices.Contains(nodes, f.node) {
			nodes = append(nodes, f.node)
		}
	}

	slog.InfoContext(ctx, "Served degraded read",
		"bucket", bucket, "key", key,
		"reconstructed", reconstructed, "reasons", reasons, "nodes", nodes,
		"read_ms", took.Milliseconds())
}

// slowShardFloor is the delivered rate below which a shard read is worth naming
// its node for. A degrading node should be visible before it takes something
// down, and a rate says that where an absolute duration cannot: two seconds is
// healthy for a large block and hopeless for a small one.
const slowShardFloor = 8 << 20 // bytes per second

// slowShardMinBytes is the least a shard may deliver before its rate is worth
// reading at all. A shard this size takes 32ms at the floor, well clear of the
// round trip that would otherwise be the whole of the window it is timed over.
const slowShardMinBytes = 256 << 10

// shardBelowFloor reports whether a shard delivered slowly enough to name its
// node for. A shard that arrived in one round trip is not judged: active is
// then the latency, and bytes over a latency is not a throughput.
//
// Losing the small-object case costs no coverage. A degrading node shows up in
// stalls, in the hedge and in connection eviction, none of which is a rate.
func shardBelowFloor(bytes int64, active time.Duration) bool {
	if bytes < slowShardMinBytes || active <= 0 {
		return false
	}

	return bytes*int64(time.Second)/int64(active) < slowShardFloor
}

// hedgeProbeInterval is how often the stripe loop asks whether a shard is still
// delivering. Fine enough that a stall is caught well inside the delay, coarse
// enough to cost nothing on a healthy read.
const hedgeProbeInterval = 25 * time.Millisecond

// shardStallWindow is how long a shard that was delivering may deliver nothing
// before parity replaces it. Well below the blob client's own idle timeout,
// which aborts the transfer rather than routing around it.
const shardStallWindow = time.Second

// shardOpenTimeout caps the request and response envelope of a shard read.
// Those are small and fixed, so a total bound is the right one for them: a
// node that accepts a stream and never answers otherwise spends the whole
// request on itself, and a generous caller is punished hardest.
//
// It deliberately does not cover the body. The shard that follows is bounded
// by progress instead, which is the only bound that a 16 GiB shard and a
// stalled node can both be measured against.
const shardOpenTimeout = 5 * time.Second

// hedgeDelay is how long a shard gets to produce its first byte, measured from
// the moment a peer answered, before parity is fetched in its place. It bounds
// only silence: a shard delivering steadily is never hedged, whatever it is
// delivering at.
const hedgeDelay = 250 * time.Millisecond

// shardConvictionWindow is how long a shard may deliver nothing before it is
// treated as gone rather than slow. Past it, replacing the shard may spend the
// parity unit the hedge reserve holds back, which is the right call: the
// reserve exists for a genuine failure and this has become one.
//
// The same 5s as shardOpenTimeout, for the same reason. Without it a stalled
// shard falls to the blob client's 30s idle timeout, which is a correct read
// and far too slow a one.
const shardConvictionWindow = 5 * time.Second

// deleteObject removes an object's shards at the generation its placement
// names, so a write that lands at the same positions meanwhile keeps its own.
func deleteObject(ctx context.Context, bc BlobClient, bucket, key string, objectHash [32]byte, place ObjectToShardNodes) error {
	return fanOutDelete(ctx, bucket, key, place, func(node config.NodeID, index uint32) (*blob.DeleteResponse, error) {
		return bc.DeleteEpoch(ctx, node, blob.CommitRequest{Key: objectHash, Index: index, Epoch: place.WriteEpoch})
	})
}

// deletePartShards removes every generation of a multipart part's shards. An
// object at the part's hidden key shares the hash, so it loses its shards too.
func deletePartShards(ctx context.Context, bc BlobClient, bucket, key string, partHash [32]byte, place ObjectToShardNodes) error {
	return fanOutDelete(ctx, bucket, key, place, func(node config.NodeID, index uint32) (*blob.DeleteResponse, error) {
		return bc.Delete(ctx, node, blob.DeleteRequest{Key: partHash, Index: index})
	})
}

// fanOutDelete sends one shard delete to every position a placement names
// and returns the first failure.
func fanOutDelete(
	ctx context.Context, bucket, key string, place ObjectToShardNodes,
	send func(node config.NodeID, index uint32) (*blob.DeleteResponse, error),
) error {
	nodes := place.AllNodes()
	var wg sync.WaitGroup
	errCh := make(chan error, len(nodes))

	for i, node := range nodes {
		index := uint32(i)
		wg.Go(func() {
			start := time.Now()
			resp, err := send(node, index)
			recordShardOutcome(ctx, telemetry.ShardOpDelete, node, start, err)
			if err != nil {
				slog.Error("deleteObject: delete failed", "node", node, "error", err)
				errCh <- err
				return
			}

			if !resp.Deleted {
				slog.Warn("deleteObject: shard not found on node", "node", node, "shardIndex", index)
			} else {
				slog.Debug("deleteObject: deleted shard", "node", node, "shardIndex", index, "bucket", bucket, "key", key)
			}
		})
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}

	return nil
}

// releaseSuperseded tells the nodes behind a replaced placement record that its
// generation is finished with, which is the only thing that makes the disk
// reclaimable: the sweep never reclaims a generation nobody released.
//
// handoff is the node one step off the stripe, which is never recorded in a
// placement, so it is passed in and released at every index. A shard only
// lands there when its owner refused, and nothing else would ever name it.
//
// Best-effort by construction: the object is already durable and visible, and
// a node that cannot be reached must not fail a write that has landed. A
// release that does not arrive costs disk until the generation is released
// again or the store is compacted, not correctness.
func releaseSuperseded(
	ctx context.Context, bc BlobClient, objectHash [32]byte, previous []byte, mine uint64, handoff config.NodeID,
) {
	if len(previous) == 0 {
		return
	}
	prev, err := DecodePlacement(previous)
	if err != nil || prev.WriteEpoch == mine || prev.Size == 0 {
		return
	}

	release := func(wg *sync.WaitGroup, node config.NodeID, index int) {
		wg.Go(func() {
			if err := bc.Release(ctx, node, blob.ReleaseRequest{
				Key:   objectHash,
				Index: uint32(index), //nolint:gosec // G115: index bounded by DataShards + ParityShards (small uint).
				Epoch: prev.WriteEpoch,
			}); err != nil {
				slog.DebugContext(ctx, "Could not release a superseded generation; its disk is held until it is released again",
					"node", node, "index", index,
					"epoch", fmt.Sprintf("%016x", prev.WriteEpoch), "err", err)
			}
		})
	}

	var wg sync.WaitGroup
	nodes := prev.AllNodes()
	for index, node := range nodes {
		release(&wg, node, index)
		if handoff != 0 && handoff != node {
			release(&wg, handoff, index)
		}
	}
	wg.Wait()
}

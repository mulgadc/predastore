package handlers

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/gate/placement"
	"github.com/mulgadc/predastore/internal/telemetry"
)

// GetObject serves GET /{bucket}/{key}, reconstructing the object from its
// shards and honouring a byte range when one is asked for.
func GetObject(mc MetaClient, bc BlobClient, ring *placement.Ring, cache *BucketCache, cfg Config) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		resource, ok := routedObject(w, r)
		if !ok {
			return
		}
		bucket, key := resource.Bucket.Name, resource.Key

		// GET /{bucket}/{key}?acl — the object route resolves the key before any
		// placement lookup runs, so answering here does not read the object.
		if r.URL.Query().Has("acl") {
			WriteS3Error(w, r, http.StatusNotImplemented, "NotImplemented", "ACL is not implemented")
			return
		}

		if err := checkResponseOverrides(r); err != nil {
			HandleError(w, r, err)
			return
		}

		// -1 for both ends means "no Range header"; any value >= 0 is a range request.
		rangeStart, rangeEnd := parseRangeHeader(r.Header.Get("Range"))

		phase := time.Now()
		if err := requireBucket(ctx, mc, cache, bucket); err != nil {
			HandleError(w, r, err)
			return
		}
		phase = recordPhase(ctx, telemetry.GateOpGet, telemetry.PhaseBucketCheck, phase)

		target, err := resolveReadTarget(ctx, mc, cache, bucket, key, r.URL.Query().Get("versionId"))
		if err != nil {
			handleVersionedReadErr(w, r, key, target, err)
			return
		}

		place, size, err := loadPlacementByHash(ctx, mc, ring, cfg, target.hash)
		if err != nil {
			HandleError(w, r, placementReadError(ctx, bucket, key, err))
			return
		}
		recordPhase(ctx, telemetry.GateOpGet, telemetry.PhaseMetaPlacement, phase)

		setVersionIDHeader(w.Header(), target.versionID)
		// Evaluated before the range, so a failing condition serves no part.
		if answerReadPreconditions(w, r, place) {
			return
		}
		place.Attributes = withResponseOverrides(place.Attributes, r.URL.Query())
		handoff := handoffNode(ring, cfg, target.hash)
		serveObject(ctx, w, r, bc, cfg, bucket, key, target.hash, place, size, rangeStart, rangeEnd, handoff)
	})
}

// serveObject streams an object, or a range of one, to the client.
//
// The first stripe is read before any header is sent. That bounds nothing --
// it is one stripe either way -- but it is what lets the response report the
// reconstruction it cost: after WriteHeader nothing can be added, and an object
// small enough to be a single stripe is fully known by then. On a longer object
// a shard lost after the header has gone reaches the log and the metric but not
// the header, which is why the count there is a floor rather than a total.
func serveObject(
	ctx context.Context, w http.ResponseWriter, r *http.Request,
	bc BlobClient, cfg Config, bucket, key string, objectHash [32]byte,
	place ObjectToShardNodes, size, rangeStart, rangeEnd int64, handoff config.NodeID,
) {
	status := http.StatusOK
	start, end := int64(0), size-1
	var contentRange string
	if rangeStart >= 0 || rangeEnd >= 0 {
		var ok bool
		if start, end, ok = resolveRange(size, rangeStart, rangeEnd); !ok {
			HandleError(w, r, model.ErrInvalidRangeError)
			return
		}
		status = http.StatusPartialContent
		contentRange = fmt.Sprintf("bytes %d-%d/%d", start, end, size)
	}

	header := func(length int64, degraded int) {
		if degraded > 0 {
			w.Header().Set(degradedHeader, strconv.Itoa(degraded))
		}
		setAttributeHeaders(w.Header(), place.Attributes)
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		// A record with no stored digest omits the ETag rather than serving the
		// old name-derived value: a client comparing that against the body it
		// just fetched would never see a match, and would retry forever.
		if etag, ok := place.ETag(); ok {
			w.Header().Set("ETag", etag)
		}
		setSSEHeader(w.Header())
		w.Header().Set("Last-Modified", lastModified(place))
		if contentRange != "" {
			w.Header().Set("Content-Range", contentRange)
		}
		w.WriteHeader(status)
	}

	// An empty object has no shards: the write path stores none, because the
	// blob protocol has no zero-length value to store.
	if size == 0 {
		header(0, 0)
		return
	}

	// A range inside one block is one ranged read of one shard, which is what
	// makes a small read of a large object cost a small read. A short range
	// across blocks is one such read per block: the data shards hold the
	// object's own bytes, so parity is needed only if one of them fails.
	lay := newLayout(cfg.DataShards, size, place.BlockSize)
	if status == http.StatusPartialContent {
		var (
			parts [][]byte
			rErr  error
			tried = true
		)
		switch {
		case lay.contiguous(start, end):
			shardIdx, at := lay.locate(start)
			var data []byte
			data, rErr = readRangeHedged(ctx, bc, cfg, objectHash, place, shardIdx, at, end-start+1, handoff)
			parts = [][]byte{data}
		case end-start+1 <= min(lay.blockSize, directRangeLimit):
			pieces := lay.pieces(start, end)
			if cfg.StreamRangeReads && len(pieces) == 2 {
				parts, rErr = readPiecesConcurrently(ctx, bc, cfg, objectHash, place, pieces, handoff)
			} else {
				parts, rErr = readPieces(ctx, bc, cfg, objectHash, place, pieces, handoff)
			}
		default:
			tried = false
		}
		if tried && rErr == nil {
			header(end-start+1, 0)
			for _, part := range parts {
				if _, wErr := w.Write(part); wErr != nil {
					slog.DebugContext(ctx, "failed to write response body", "error", wErr)
					return
				}
			}
			return
		}
		if tried {
			slog.WarnContext(ctx, "Direct shard range read failed, falling back to reconstruction", "err", rErr)
		}
	}

	// A range that crosses a block still reads whole stripes, because a stripe
	// is what parity rebuilds, but only the ones it touches. The lead-in from
	// the stripe boundary up to start is read and dropped.
	began := time.Now()
	reader, err := newStripeReader(ctx, bc, cfg, objectHash, place, handoff, withStart(start))
	if err != nil {
		HandleError(w, r, model.NewS3Error(model.ErrInternalError, err.Error(), 500))
		return
	}
	defer reader.close(ctx)

	// Taken from the reader's own layout, so the offset it opened at and the
	// lead-in dropped here cannot disagree.
	stripeAt, _ := reader.lay.stripeStart(start)

	first, n, err := reader.next(ctx)
	if err != nil {
		HandleError(w, r, model.NewS3Error(model.ErrInternalError,
			fmt.Sprintf("reconstruction failed: %v", err), 500))
		return
	}

	header(end-start+1, reader.reconstructed)

	out := &windowWriter{dst: w, skip: start - stripeAt, limit: end - start + 1}
	if err := drain(ctx, reader, out, first, n, stripeAt, end+1); err != nil {
		// The header and part of the body have gone; the only honest signal
		// left is to stop short of Content-Length, which every client treats
		// as the failure it is.
		slog.ErrorContext(ctx, "Object read failed after the response began",
			"bucket", bucket, "key", key, "error", err)
		return
	}
	reportDegradedRead(ctx, bucket, key, reader.failures, reader.reconstructed, time.Since(began))
}

// readPieces reads the pieces of a range from their data shards one after
// another, each with the hedge, and returns them in order. The first failure
// ends it, and the caller falls back to the stripes. Measured on a loopback
// cluster, reading the pieces in parallel was no faster.
func readPieces(
	ctx context.Context, bc BlobClient, cfg Config, objectHash [32]byte,
	place ObjectToShardNodes, pieces []piece, handoff config.NodeID,
) ([][]byte, error) {
	parts := make([][]byte, len(pieces))
	for i, p := range pieces {
		data, err := readRangeHedged(ctx, bc, cfg, objectHash, place, p.shard, p.at, p.length, handoff)
		if err != nil {
			return nil, err
		}
		parts[i] = data
	}
	return parts, nil
}

// readPiecesConcurrently reads every piece at once, each with the hedge, and
// returns them in order once all are in. The first failure cancels the rest
// and is returned, so the caller still falls back before any byte is written.
func readPiecesConcurrently(
	ctx context.Context, bc BlobClient, cfg Config, objectHash [32]byte,
	place ObjectToShardNodes, pieces []piece, handoff config.NodeID,
) ([][]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		index int
		data  []byte
		err   error
	}
	results := make(chan result, len(pieces))
	for i, p := range pieces {
		go func() {
			data, err := readRangeHedged(ctx, bc, cfg, objectHash, place, p.shard, p.at, p.length, handoff)
			results <- result{index: i, data: data, err: err}
		}()
	}

	parts := make([][]byte, len(pieces))
	for range pieces {
		res := <-results
		if res.err != nil {
			return nil, res.err
		}
		parts[res.index] = res.data
	}
	return parts, nil
}

// directRangeLimit is the longest range across blocks served from the data
// shards directly. Beyond it the stripe reader, which streams every shard at
// once from pooled blocks, was measured faster and lighter.
const directRangeLimit = 2 << 20

// readExactly reads a ranged shard answer into one buffer of the length asked
// for. A range's size is known, so growing a buffer to fit would only copy it;
// an answer shorter or longer than asked is an error.
func readExactly(r io.Reader, length int64) ([]byte, error) {
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, fmt.Errorf("want %d bytes: %w", length, err)
	}
	var extra [1]byte
	if n, _ := r.Read(extra[:]); n > 0 {
		return nil, fmt.Errorf("answer is longer than the %d bytes asked for", length)
	}

	return data, nil
}

// resolveRange clamps a requested range to the object, reporting whether what
// is left is satisfiable.
func resolveRange(size, reqStart, reqEnd int64) (start, end int64, ok bool) {
	start, end = reqStart, reqEnd
	if start < 0 {
		start = 0
	}
	if end < 0 || end >= size {
		end = size - 1
	}
	if start > end || start >= size {
		return 0, 0, false
	}

	return start, end, true
}

// parseRangeHeader extracts a single byte range. An absent or unparseable
// header yields (-1, -1), meaning the whole object.
func parseRangeHeader(header string) (start, end int64) {
	start, end = -1, -1
	if !strings.HasPrefix(header, "bytes=") {
		return start, end
	}
	spec := header[len("bytes="):]
	idx := strings.Index(spec, "-")
	if idx < 0 {
		return start, end
	}
	if idx > 0 {
		start, _ = strconv.ParseInt(spec[:idx], 10, 64)
	}
	if idx < len(spec)-1 {
		end, _ = strconv.ParseInt(spec[idx+1:], 10, 64)
	}
	return start, end
}

// degradedHeader reports how many shards a GET had to reconstruct. It is not
// an error signal: the response is a complete, correct object either way.
const degradedHeader = "X-Spx-Degraded"

// degradedWriteHeader reports how many shards a PUT could not place. Also not
// an error signal: the object is durable, but it survives fewer further losses
// than a full-width write until repair restores the missing shards.
const degradedWriteHeader = "X-Spx-Degraded-Write"

// handoffHeader reports how many shards a PUT placed away from their owner.
// The stripe is complete and the object is as redundant as a full-width write;
// what is outstanding is only that the shards are not yet where the record
// says, which repair settles.
const handoffHeader = "X-Spx-Handoff"

// readRangeFromSingleShard reads length bytes from one data shard starting at
// at: the fast path when the whole range lands inside one block. The layout
// has already resolved where that is, so there is no shard arithmetic here.
func readRangeFromSingleShard(ctx context.Context, bc BlobClient, objectHash [32]byte, place ObjectToShardNodes, shardIdx int, at, length int64) (data []byte, err error) {
	if shardIdx >= len(place.DataShardNodes) {
		return nil, fmt.Errorf("shard index %d out of range", shardIdx)
	}

	nodeNum := place.DataShardNodes[shardIdx]
	objectRequest := blob.GetRequest{
		Key:        objectHash,
		Index:      uint32(shardIdx), //nolint:gosec // G115: shardIdx bounded by DataShards (small uint).
		RangeStart: at,
		RangeEnd:   at + length - 1,
		Epoch:      place.WriteEpoch,
	}

	start := time.Now()
	defer func() {
		recordShardOutcome(ctx, telemetry.ShardOpRead, nodeNum, start, err)
		// Only successes shape the hedge delay. A read that failed reports how
		// long the failure took, which is a timeout far above the mean and
		// would push the delay towards never hedging.
		if err == nil {
			shardLatency.observe(nodeNum, time.Since(start))
		}
	}()

	reader, err := bc.Get(ctx, nodeNum, objectRequest)
	if err != nil {
		return nil, fmt.Errorf("get range from node %d: %w", nodeNum, err)
	}
	defer reader.Close() // CRITICAL: Close to release the stream back to the pool

	data, err = readExactly(reader, length)
	if err != nil {
		return nil, fmt.Errorf("read range data: %w", err)
	}

	return data, nil
}

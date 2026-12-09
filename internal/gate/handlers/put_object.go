package handlers

import (
	"context"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/minio/crc64nvme"
	"github.com/mulgadc/bluebottle/pkg/sigv4"
	"github.com/mulgadc/predastore/internal/gate/chunked"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/gate/placement"
	"github.com/mulgadc/predastore/internal/telemetry"
)

// PutObject serves PUT /{bucket}/{key}: the body is erasure coded across the
// blob nodes as it is read, and its placement recorded in global state under
// both the object hash and the listing key.
func PutObject(mc MetaClient, bc BlobClient, ring *placement.Ring, cache *BucketCache, cfg Config) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		resource, ok := routedObject(w, r)
		if !ok {
			return
		}
		bucket, key := resource.Bucket.Name, resource.Key
		cond, conditional, unsupported := parseWriteCondition(r.Header)
		if unsupported {
			WriteS3Error(w, r, http.StatusNotImplemented, "NotImplemented",
				"This conditional write is not implemented")
			return
		}
		if conditional && cfg.NoIntentPass {
			WriteS3Error(w, r, http.StatusNotImplemented, "NotImplemented",
				"Conditional writes need the reaper, which is disabled")
			return
		}

		// PUT /{bucket}/{key}?acl — answering 200 here would discard the ACL the
		// caller sent rather than say object ACLs are not supported.
		if r.URL.Query().Has("acl") {
			WriteS3Error(w, r, http.StatusNotImplemented, "NotImplemented", "ACL is not implemented")
			return
		}

		phase := time.Now()
		if err := requireBucket(ctx, mc, cache, bucket); err != nil {
			HandleError(w, r, err)
			return
		}
		phase = recordPhase(ctx, telemetry.GateOpPut, telemetry.PhaseBucketCheck, phase)

		attrs, err := attributesFromRequest(r.Header)
		if err != nil {
			HandleError(w, r, err)
			return
		}

		body, size, dec := decodeBody(r)
		if size < 0 {
			HandleError(w, r, model.ErrMissingContentLengthError)
			return
		}
		// Refused before placement, so an oversized body is never read and no
		// shard is prepared for it.
		if size > model.MaxPutObjectSize {
			HandleError(w, r, model.NewS3Error(model.ErrEntityTooLarge,
				"Your proposed upload exceeds the maximum allowed size", http.StatusBadRequest))
			return
		}

		wantCRC, ebs, err := ebsChecksum(r, dec != nil)
		if err != nil {
			HandleError(w, r, err)
			return
		}

		// The ETag is MD5 over the body, teed off the read the write path
		// already performs rather than a second pass over a buffered copy.
		// An EBS chunk is checked with CRC64NVME instead and pays for no MD5.
		var digest hash.Hash
		var crc hash.Hash64
		if ebs {
			crc = crc64nvme.New()
			digest = crc
		} else {
			digest = model.NewPartETagHasher()
		}

		if conditional {
			conditionalWrite(w, r, &conditionalPut{
				mc: mc, bc: bc, ring: ring, cache: cache, cfg: cfg,
				bucket: bucket, key: key, cond: cond,
				body: io.TeeReader(body, digest), size: size,
				seal: func(place *ObjectToShardNodes) error {
					return sealRecord(r, dec, place, attrs, digest, crc, wantCRC, ebs)
				},
				ebs: ebs, phase: phase,
			})
			return
		}

		// Which shard set this write lands in is settled before the first byte
		// moves, because the shards are addressed by the hash. On a versioned
		// bucket that is a hash of its own, so the previous version stays live.
		target, err := resolveWriteTarget(ctx, mc, cache, bucket, key)
		if err != nil {
			HandleError(w, r, model.NewS3Error(model.ErrInternalError, err.Error(), 500))
			return
		}
		objectHash := target.hash

		// Placement, and the write epoch every shard is stamped with, are fixed
		// before the first byte moves: the record the read path will dial has to
		// be the same list the shards were written to.
		place, err := placeShards(ctx, ring, cfg, objectHash, size)
		if err != nil {
			HandleError(w, r, epochError(err, err.Error()))
			return
		}

		written, err := writeObject(ctx, bc, cfg, ring, io.TeeReader(body, digest), size, objectHash, place)
		recordPhase(ctx, telemetry.GateOpPut, telemetry.PhaseShardFanout, phase)
		if err != nil {
			slog.ErrorContext(ctx, "putObject: shard distribution failed", "error", err)
			telemetry.RecordObjectWrite(ctx, telemetry.WriteOutcomeFailed, writeFailureReason(err))
			abortShards(ctx, bc, objectHash, place, written)
			HandleError(w, r, mapPutErr(err))
			return
		}

		// Shards are prepared but invisible until the placement lands below, so a
		// body that fails its payload check leaves the previous object intact.
		if err := sealRecord(r, dec, &place, attrs, digest, crc, wantCRC, ebs); err != nil {
			abortShards(ctx, bc, objectHash, place, written)
			HandleError(w, r, err)
			return
		}

		record, err := EncodePlacement(place)
		if err != nil {
			abortShards(ctx, bc, objectHash, place, written)
			HandleError(w, r, model.NewS3Error(model.ErrInternalError, err.Error(), 500))
			return
		}

		// Publish shards before the placement record, so the record can never
		// name a generation the shards have not reached. It may name one they
		// have already passed, and the blob store retains superseded
		// generations for exactly that reason. Too few committed and the write
		// fails here, before the swap, so the previous version stays current.
		overtaken, err := commitShards(ctx, bc, objectHash, place, &written, cfg.MinShards())
		if err != nil {
			failBelowCommitFloor(ctx, w, r, bc, objectHash, place, written, err)
			return
		}
		if overtaken > 0 {
			slog.InfoContext(ctx, "A newer write overtook this one",
				"shards_superseded", overtaken,
				"epoch", fmt.Sprintf("%016x", place.WriteEpoch))
		}

		// Object hash -> shard placement is the visibility point, and reaching
		// the replicated log is what acknowledges this PUT, so the record that
		// arrives last is the write S3 reports. Swapping rather than writing
		// tells this writer which generation it displaced.
		phase = time.Now()
		previous, err := metaSwap(ctx, mc, model.TableObjects, string(objectHash[:]), record)
		if err != nil {
			telemetry.RecordObjectWrite(ctx, telemetry.WriteOutcomeFailed, telemetry.WriteReasonMeta)
			HandleError(w, r, model.NewS3Error(model.ErrInternalError, err.Error(), 500))
			return
		}
		phase = recordPhase(ctx, telemetry.GateOpPut, telemetry.PhaseMetaPlacement, phase)
		// Nothing is superseded on a versioned write: the record this one
		// replaced belongs to a different hash and is still a live version.
		if !target.versioned {
			releaseSuperseded(ctx, bc, objectHash, previous, place.WriteEpoch, handoffNode(ring, cfg, objectHash))
		}

		// The index row before the listing key, so a version is enumerable by the
		// time it is current. The other order can leave the current version of a
		// key missing from its own version listing.
		if err := indexWrite(ctx, mc, bucket, key, target, place); err != nil {
			telemetry.RecordObjectWrite(ctx, telemetry.WriteOutcomeFailed, telemetry.WriteReasonMeta)
			HandleError(w, r, model.NewS3Error(model.ErrInternalError, err.Error(), 500))
			return
		}

		// Listing key -> object hash, for ListObjects.
		if err := metaPut(ctx, mc, model.TableObjects, objectARN(bucket, key), objectHash[:]); err != nil {
			telemetry.RecordObjectWrite(ctx, telemetry.WriteOutcomeFailed, telemetry.WriteReasonMeta)
			HandleError(w, r, model.NewS3Error(model.ErrInternalError, err.Error(), 500))
			return
		}
		recordPhase(ctx, telemetry.GateOpPut, telemetry.PhaseMetaListing, phase)

		// Counted only once both keys have landed: until then the shards exist
		// but nothing references them, which is not an object.
		written.recordObjectWriteSuccess(ctx, cfg.DataShards)
		answerPut(w, r, written, place, ebs, target.versionID)
	})
}

// sealRecord finishes the body and stamps the record with its digest and
// attributes. The record must carry the digest before any metadata names it:
// from then on it is what every read will demand.
func sealRecord(
	r *http.Request, dec *chunked.Decoder, place *ObjectToShardNodes, attrs ObjectAttributes,
	digest hash.Hash, crc hash.Hash64, wantCRC uint64, ebs bool,
) error {
	if err := finishPayload(r, dec); err != nil {
		return err
	}
	if ebs {
		if crc.Sum64() != wantCRC {
			return model.ErrBadDigestCRC64NVMEError
		}
		place.Digest = ebsDigest(wantCRC, place.Size)
	} else {
		place.Digest = digest.Sum(nil)
	}
	place.Attributes = attrs
	return nil
}

// answerPut writes a successful PutObject's response.
func answerPut(w http.ResponseWriter, r *http.Request, written writeResult, place ObjectToShardNodes, ebs bool, versionID string) {
	// Nearfull writes still succeed; the header lets clients back off before
	// hitting the hard 507 rejection.
	if written.poolNearFull {
		w.Header().Set("X-Predastore-Pool-Pressure", "nearfull")
	}
	// The write is durable and correct; what it is short of is redundancy,
	// until repair restores the shards that did not land. A caller writing
	// something it cannot reproduce deserves to know that.
	if written.degraded() {
		w.Header().Set(degradedWriteHeader, strconv.Itoa(written.shortBy()))
	}
	if len(written.handoff) > 0 {
		w.Header().Set(handoffHeader, strconv.Itoa(len(written.handoff)))
	}
	if etag, ok := place.ETag(); ok {
		w.Header().Set("ETag", etag)
	}
	setSSEHeader(w.Header())
	if ebs {
		w.Header().Set(crc64nvmeHeader, r.Header.Get(crc64nvmeHeader))
		w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
	}
	setVersionIDHeader(w.Header(), versionID)
	w.WriteHeader(http.StatusOK)
}

// recordPhase records the time since start as one phase of an object request
// and returns the instant the next phase begins, so chained phases share a
// single clock read at each boundary and cannot overlap each other.
func recordPhase(ctx context.Context, op, phase string, start time.Time) time.Time {
	now := time.Now()
	telemetry.RecordObjectPhase(ctx, op, phase, now.Sub(start).Seconds())
	return now
}

// finishPayload finishes a framed body, where the remainder is the terminating chunk
// and the trailers: the write path stops at the decoded length, so without this
// the chunk signature closing the chain and the trailing checksum are never
// read. Draining has to go through the decoder for that reason — draining
// r.Body would read those bytes around every check the decoder makes on them.
func finishPayload(r *http.Request, dec *chunked.Decoder) error {
	if r.Body == nil {
		return nil
	}

	var rest io.Reader = r.Body
	if dec != nil {
		rest = dec
	}

	if _, err := io.Copy(io.Discard, rest); err != nil {
		return mapChunkedErr(err)
	}

	if dec == nil {
		return nil
	}

	// Two independent promises: the sentinel the client signed, and X-Amz-Trailer
	// on the request. The header binds an unauthenticated write, which signs no
	// sentinel, so neither alone is enough to decide the trailer was optional.
	_, _, sent := dec.ChecksumTrailer()
	promised := dec.PromisesChecksum() || SignedPayloadFrom(r.Context()).PromisesTrailer()
	if !sent && !promised {
		return nil
	}
	if err := dec.VerifyTrailerChecksum(); err != nil {
		return mapChecksumErr(err)
	}

	return nil
}

// mapChecksumErr separates a body that failed its checksum from one that never
// supplied a usable one. The first is a mismatch; the second is a request whose
// integrity promise cannot be honoured, which is malformed.
func mapChecksumErr(err error) error {
	switch {
	case errors.Is(err, chunked.ErrChecksumMissing),
		errors.Is(err, chunked.ErrChecksumUndeclared):
		return model.ErrMalformedChunkedBodyError
	default:
		return model.ErrChecksumMismatchError
	}
}

// mapChunkedErr turns a framing failure into the response S3 gives for it. A
// broken signature chain is an authentication failure; anything else about the
// framing is a malformed request. Neither is a 500: both are the client's.
func mapChunkedErr(err error) error {
	switch {
	case errors.Is(err, sigv4.ErrContentSHA256Mismatch):
		return model.ContentSHA256Mismatch(err)
	case errors.Is(err, chunked.ErrChunkSignature):
		return model.ErrSignatureDoesNotMatchError
	case errors.Is(err, chunked.ErrMalformedFraming):
		return model.ErrMalformedChunkedBodyError
	default:
		return model.NewS3Error(model.ErrInternalError, "Failed to read the request body", 500)
	}
}

// decodeBody unwraps aws-chunked framing when the client used it, so the rest
// of the write path only ever sees object bytes, and reports how many of those
// bytes to expect. The count is negative when the request declared no length.
// The decoder comes back with them so the caller can finish the body through
// it, and is nil when the body carries no framing.
func decodeBody(r *http.Request) (io.Reader, int64, *chunked.Decoder) {
	if r.Body == nil {
		return http.NoBody, 0, nil
	}
	if !bodyIsFramed(r) {
		return r.Body, r.ContentLength, nil
	}

	var opts []chunked.Option
	if chain := SignedPayloadFrom(r.Context()).Chain; chain != nil {
		opts = append(opts, chunked.WithChain(chain))
	}
	// X-Amz-Trailer names the trailers to come, and hashing has to start before
	// the body is read, so the promise is what selects the algorithm.
	if promised := r.Header.Values("X-Amz-Trailer"); len(promised) > 0 {
		opts = append(opts, chunked.WithTrailerChecksums(splitHeaderList(promised)))
	}

	// Content-Length on a chunked request measures the framing, not the object,
	// so the decoded length is the only size the splitter can use. An absent or
	// unparseable header leaves the object size undeclared.
	decodedLen, err := strconv.ParseInt(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 64)
	if err != nil || decodedLen < 0 {
		dec := chunked.NewDecoder(r.Body, 0, opts...)
		return dec, -1, dec
	}
	// The write path stops at the declared length, so the decoder has to hold
	// the body to it as well; otherwise a short declaration stores a truncated
	// object whose checksum still verifies over everything that was sent.
	opts = append(opts, chunked.WithDeclaredLength(decodedLen))
	dec := chunked.NewDecoder(r.Body, decodedLen, opts...)
	return dec, decodedLen, dec
}

// splitHeaderList flattens a header that may repeat and may also carry a
// comma-separated list in one value.
func splitHeaderList(values []string) []string {
	var out []string
	for _, v := range values {
		for part := range strings.SplitSeq(v, ",") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}

// bodyIsFramed reports whether the body carries aws-chunked framing.
//
// The sentinel the client signed decides it, not Content-Encoding: AWS
// documents that header as optional on a chunked upload and permits
// "aws-chunked, gzip", and it is not a signed header, so anything on the path
// can add or remove it. Getting this wrong stores the framing as object data
// and answers 200.
//
// An unauthenticated request signs nothing, so there the header is all there is.
func bodyIsFramed(r *http.Request) bool {
	payload := SignedPayloadFrom(r.Context())
	if payload.Signed {
		return payload.Framed()
	}
	for enc := range strings.SplitSeq(r.Header.Get("Content-Encoding"), ",") {
		if strings.EqualFold(strings.TrimSpace(enc), "aws-chunked") {
			return true
		}
	}
	return false
}

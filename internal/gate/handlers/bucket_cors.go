package handlers

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/mulgadc/bluebottle/pkg/sigv4"
	"github.com/mulgadc/predastore/internal/gate/chunked"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
)

// maxCORSBody is the largest PutBucketCors document S3 accepts.
const maxCORSBody = 64 * 1024

// verifiedChecksums are the x-amz-checksum-* algorithms this gate can verify.
// unverifiedChecksums are the others S3 accepts, which are refused here
// rather than taken on trust.
var (
	verifiedChecksums   = []string{"crc32", "crc32c", "crc64nvme", "sha1", "sha256"}
	unverifiedChecksums = []string{"sha512", "md5", "xxhash64", "xxhash3", "xxhash128"}
)

// PutBucketCors serves PUT /{bucket}?cors, replacing the bucket's rules.
func PutBucketCors(mc MetaClient, cache *BucketCache) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		bucket, authorized, ok := corsBucket(w, r, mc, cache)
		if !ok {
			return
		}

		if err := requireDigest(r.Header); err != nil {
			HandleError(w, r, err)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxCORSBody+1))
		if err != nil {
			if errors.Is(err, sigv4.ErrContentSHA256Mismatch) {
				HandleError(w, r, err)
				return
			}
			HandleError(w, r, model.NewS3Error(model.ErrMalformedXML,
				"The CORS configuration could not be read", http.StatusBadRequest))
			return
		}
		if len(body) > maxCORSBody {
			writeS3ErrorBody(w, r, http.StatusBadRequest, S3Error{Code: "MaxMessageLengthExceeded",
				Message: "Your request was too big.", MaxMessageLengthBytes: maxCORSBody})
			return
		}
		if err := verifyDigest(r.Header, body); err != nil {
			HandleError(w, r, err)
			return
		}
		rules, invalid := parseCORSConfiguration(body)
		if invalid != nil {
			WriteS3Error(w, r, http.StatusBadRequest, invalid.code, invalid.message)
			return
		}

		rec := &corsRecord{BucketCreated: authorized.CreationDate, Rules: rules}
		row, err := json.Marshal(rec)
		if err != nil {
			HandleError(w, r, model.NewS3Error(model.ErrInternalError, "failed to encode the CORS configuration: "+err.Error(), 500))
			return
		}
		write := meta.TxnWrite{Key: []byte(TableKey(model.TableBucketCORS, bucket)), Value: row}
		if err := commitBucketControl(ctx, mc, cache, bucket, authorized, write); err != nil {
			HandleError(w, r, err)
			return
		}
		cache.cors.store(bucket, rec)
		w.WriteHeader(http.StatusOK)
	})
}

// GetBucketCors serves GET /{bucket}?cors. It reads state rather than the
// cache, so a client that has just changed the rules reads them back.
func GetBucketCors(mc MetaClient, cache *BucketCache) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		bucket, authorized, ok := corsBucket(w, r, mc, cache)
		if !ok {
			return
		}

		rec, err := cache.cors.load(ctx, mc, bucket)
		if err != nil {
			HandleError(w, r, model.NewS3Error(model.ErrInternalError, "failed to read the CORS configuration: "+err.Error(), 500))
			return
		}
		if rec == nil || !rec.boundTo(authorized) {
			writeS3ErrorBody(w, r, http.StatusNotFound, S3Error{Code: "NoSuchCORSConfiguration",
				Message: "The CORS configuration does not exist", BucketName: bucket})
			return
		}
		if err := writeXML(w, http.StatusOK, corsConfiguration{Xmlns: s3Namespace, Rules: rec.Rules}); err != nil {
			slog.DebugContext(ctx, "failed to write XML response", "error", err)
		}
	})
}

// DeleteBucketCors serves DELETE /{bucket}?cors. Idempotent, as on S3.
func DeleteBucketCors(mc MetaClient, cache *BucketCache) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bucket, authorized, ok := corsBucket(w, r, mc, cache)
		if !ok {
			return
		}
		write := meta.TxnWrite{Key: []byte(TableKey(model.TableBucketCORS, bucket)), Delete: true}
		if err := commitBucketControl(r.Context(), mc, cache, bucket, authorized, write); err != nil {
			HandleError(w, r, err)
			return
		}
		cache.cors.store(bucket, nil)
		w.WriteHeader(http.StatusNoContent)
	})
}

// corsBucket resolves the bucket a CORS operation addresses and the record the
// ownership check authorized. With no record, the bucket does not exist.
func corsBucket(w http.ResponseWriter, r *http.Request, mc MetaClient, cache *BucketCache) (string, *model.BucketMetadata, bool) {
	resource, ok := routedBucket(w, r)
	if !ok {
		return "", nil, false
	}
	bucket := resource.Name
	if err := requireExpectedBucketOwner(r.Context(), mc, cache, r, bucket); err != nil {
		HandleError(w, r, err)
		return "", nil, false
	}
	authorized := authorizedBucketFrom(r.Context())
	if authorized == nil {
		HandleError(w, r, model.ErrNoSuchBucketError.WithResource(bucket))
		return "", nil, false
	}
	return bucket, authorized, true
}

// commitBucketControl applies one write only while the bucket record is still
// the one the request was authorized against. A write delayed past a delete
// and a re-create of the name cannot replace the new owner's state.
func commitBucketControl(ctx context.Context, mc MetaClient, cache *BucketCache, bucket string,
	authorized *model.BucketMetadata, write meta.TxnWrite) error {
	check, err := pinBucket(ctx, mc, cache, bucket, authorized)
	if err != nil {
		return err
	}
	outcome, _, err := mc.Txn(ctx, []meta.TxnCheck{check}, []meta.TxnWrite{write})
	switch outcome {
	case meta.TxnApplied:
		return nil
	case meta.TxnMismatch:
		return model.ErrNoSuchBucketError.WithResource(bucket)
	case meta.TxnRefused:
		slog.WarnContext(ctx, "Bucket control write refused by meta", "bucket", bucket, "error", err)
		return model.NewS3Error("SlowDown", "Please reduce your request rate.", http.StatusServiceUnavailable)
	case meta.TxnUnknown:
		// The write may have applied, so this gate's copy can no longer be trusted.
	}
	cache.cors.drop(bucket)
	return model.NewS3Error(model.ErrInternalError, fmt.Sprintf("the configuration write was not confirmed: %v", err), 500)
}

// requireDigest refuses a body that names no integrity check, as S3 does for
// every configuration write, and one whose algorithm cannot be verified here.
func requireDigest(h http.Header) error {
	if alg := strings.ToLower(h.Get("X-Amz-Sdk-Checksum-Algorithm")); alg != "" &&
		h.Get("X-Amz-Checksum-"+alg) == "" && h.Get("X-Amz-Trailer") == "" {
		return model.NewS3Error(model.ErrInvalidRequest, "x-amz-sdk-checksum-algorithm specified, but no corresponding "+
			"x-amz-checksum-* or x-amz-trailer headers were found.", http.StatusBadRequest)
	}
	for _, alg := range unverifiedChecksums {
		if h.Get("X-Amz-Checksum-"+alg) != "" {
			return model.NewS3Error(model.ErrInvalidRequest,
				"The x-amz-checksum-"+alg+" algorithm is not supported for this request", http.StatusBadRequest)
		}
	}
	if h.Get("Content-MD5") != "" {
		return nil
	}
	for _, alg := range verifiedChecksums {
		if h.Get("X-Amz-Checksum-"+alg) != "" {
			return nil
		}
	}
	return model.NewS3Error(model.ErrInvalidRequest,
		"Missing required header for this request: Content-MD5 OR x-amz-checksum-*", http.StatusBadRequest)
}

// verifyDigest checks the body against every digest the request carries.
func verifyDigest(h http.Header, body []byte) error {
	if want := h.Get("Content-MD5"); want != "" {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(want))
		if err != nil || len(raw) != md5.Size {
			return model.NewS3Error("InvalidDigest", "The Content-MD5 you specified was invalid.", http.StatusBadRequest)
		}
		if sum := md5.Sum(body); !bytes.Equal(raw, sum[:]) {
			return model.NewS3Error("BadDigest", "The Content-MD5 you specified did not match what we received.", http.StatusBadRequest)
		}
	}
	for _, alg := range verifiedChecksums {
		want := strings.TrimSpace(h.Get("X-Amz-Checksum-" + alg))
		if want == "" {
			continue
		}
		if got, _ := chunked.Checksum("x-amz-checksum-"+alg, body); got != want {
			return model.NewS3Error("BadDigest",
				"The "+strings.ToUpper(alg)+" you specified did not match the calculated checksum.", http.StatusBadRequest)
		}
	}
	return nil
}

// deleteCORSRowOf removes the bucket's CORS row only while it is the row
// written for the deleted bucket, so a new bucket of the same name keeps the
// rules it has already been told are stored.
func deleteCORSRowOf(ctx context.Context, mc MetaClient, bucket string, deleted *model.BucketMetadata) error {
	if deleted == nil {
		return nil
	}
	key := TableKey(model.TableBucketCORS, bucket)
	row, err := metaLeaderGet(ctx, mc, model.TableBucketCORS, bucket)
	if errors.Is(err, meta.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var rec corsRecord
	if err := json.Unmarshal(row, &rec); err != nil {
		return err
	}
	if !rec.boundTo(deleted) {
		return nil
	}
	outcome, _, err := mc.Txn(ctx, []meta.TxnCheck{{Key: []byte(key), Value: row}},
		[]meta.TxnWrite{{Key: []byte(key), Delete: true}})
	if outcome == meta.TxnApplied || outcome == meta.TxnMismatch {
		return nil
	}
	return fmt.Errorf("CORS row delete not applied: %w", err)
}

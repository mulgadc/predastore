package handlers

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mulgadc/predastore/internal/gate/chunked"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// declaredCORS is a config-declared bucket, which has no stored record and no
// creation time, behind a store whose transactions a test can decide.
type declaredCORS struct {
	mc    *hookMeta
	cache *BucketCache
}

func newDeclaredCORS() declaredCORS {
	return declaredCORS{
		mc:    &hookMeta{fakeMeta: newFakeMeta()},
		cache: NewBucketCache([]BucketConfig{{Name: "declared"}}),
	}
}

func bucketCtx(bucket string) context.Context {
	ctx := WithBucket(context.Background(), model.Bucket{Name: bucket})
	return WithAuthorizedBucket(ctx, &model.BucketMetadata{Name: bucket})
}

func (d declaredCORS) do(t *testing.T, method string, h func(MetaClient, *BucketCache) http.Handler, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/declared?cors", bytes.NewReader(body)).WithContext(bucketCtx("declared"))
	if body != nil {
		sum := md5.Sum(body)
		req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
	}
	rr := httptest.NewRecorder()
	h(d.mc, d.cache).ServeHTTP(rr, req)
	return rr
}

// A declared bucket has no creation time to bind its rules to, so the rules
// are bound to the zero time and are served for it.
func TestDeclaredBucketCORSRoundTrip(t *testing.T) {
	d := newDeclaredCORS()
	body := corsBody(t, captureRules...)

	rr := d.do(t, http.MethodPut, PutBucketCors, body)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	rr = d.do(t, http.MethodGet, GetBucketCors, nil)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	assert.Equal(t, string(body), rr.Body.String())

	require.Equal(t, http.StatusNoContent, d.do(t, http.MethodDelete, DeleteBucketCors, nil).Code)
	rr = d.do(t, http.MethodGet, GetBucketCors, nil)
	assert.Equal(t, http.StatusNotFound, rr.Code)
	assert.Contains(t, rr.Body.String(), "<Code>NoSuchCORSConfiguration</Code>")
}

// What the client is told for each transaction outcome, and whether this
// gate keeps answering preflights from rules it can no longer trust.
func TestCORSWriteOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		outcome   meta.TxnOutcome
		status    int
		code      string
		keepCache bool
	}{
		{"bucket replaced", meta.TxnMismatch, http.StatusNotFound, "NoSuchBucket", true},
		{"refused", meta.TxnRefused, http.StatusServiceUnavailable, "SlowDown", true},
		{"unknown", meta.TxnUnknown, http.StatusInternalServerError, "InternalError", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newDeclaredCORS()
			d.cache.cors.store("declared", &corsRecord{Rules: captureRules})
			d.mc.setHook(func(int, txnFunc) (meta.TxnOutcome, []meta.TxnValue, error) {
				return tc.outcome, nil, errors.New("not applied")
			})

			rr := d.do(t, http.MethodPut, PutBucketCors, corsBody(t, captureRules[0]))

			assert.Equal(t, tc.status, rr.Code)
			assert.Contains(t, rr.Body.String(), "<Code>"+tc.code+"</Code>")
			_, cached := d.cache.cors.get("declared")
			assert.Equal(t, tc.keepCache, cached)
		})
	}
}

func TestGetBucketCorsWhenTheRulesCannotBeRead(t *testing.T) {
	d := newDeclaredCORS()
	req := httptest.NewRequest(http.MethodGet, "/declared?cors", nil).WithContext(bucketCtx("declared"))
	rr := httptest.NewRecorder()
	GetBucketCors(unreachableMeta{newFakeMeta()}, d.cache).ServeHTTP(rr, req)
	assert.Equal(t, http.StatusInternalServerError, rr.Code)
}

func TestCORSOperationWithoutAuthorizedBucket(t *testing.T) {
	d := newDeclaredCORS()
	req := httptest.NewRequest(http.MethodGet, "/gone?cors", nil).
		WithContext(WithBucket(context.Background(), model.Bucket{Name: "gone"}))
	rr := httptest.NewRecorder()
	GetBucketCors(d.mc, d.cache).ServeHTTP(rr, req)
	assert.Equal(t, http.StatusNotFound, rr.Code)
	assert.Contains(t, rr.Body.String(), "<Code>NoSuchBucket</Code>")
}

func TestPutBucketCorsDigests(t *testing.T) {
	body := corsBody(t, captureRules[0])
	crc, _ := chunked.Checksum("x-amz-checksum-crc32", body)
	for _, tc := range []struct {
		name    string
		headers map[string]string
		status  int
		code    string
	}{
		{"none", nil, http.StatusBadRequest, "InvalidRequest"},
		{"crc32", map[string]string{"X-Amz-Checksum-Crc32": crc}, http.StatusOK, ""},
		{"wrong crc32", map[string]string{"X-Amz-Checksum-Crc32": "AAAAAA=="}, http.StatusBadRequest, "BadDigest"},
		{"sha512", map[string]string{"X-Amz-Checksum-Sha512": "AAAA"}, http.StatusBadRequest, "InvalidRequest"},
		{"declared crc32 not sent", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32",
			"Content-MD5": base64.StdEncoding.EncodeToString(md5Sum(body))}, http.StatusBadRequest, "InvalidRequest"},
		{"declared crc32 sent", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32", "X-Amz-Checksum-Crc32": crc},
			http.StatusOK, ""},
		{"bad md5", map[string]string{"Content-MD5": "not base64"}, http.StatusBadRequest, "InvalidDigest"},
		{"wrong md5", map[string]string{"Content-MD5": base64.StdEncoding.EncodeToString(make([]byte, md5.Size))},
			http.StatusBadRequest, "BadDigest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newDeclaredCORS()
			req := httptest.NewRequest(http.MethodPut, "/declared?cors", bytes.NewReader(body)).WithContext(bucketCtx("declared"))
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rr := httptest.NewRecorder()
			PutBucketCors(d.mc, d.cache).ServeHTTP(rr, req)
			assert.Equal(t, tc.status, rr.Code, rr.Body.String())
			if tc.code != "" {
				assert.Contains(t, rr.Body.String(), "<Code>"+tc.code+"</Code>")
			}
		})
	}
}

func TestPutBucketCorsLimits(t *testing.T) {
	d := newDeclaredCORS()

	rr := d.do(t, http.MethodPut, PutBucketCors, bytes.Repeat([]byte(" "), maxCORSBody+1))
	assert.Equal(t, http.StatusBadRequest, rr.Code)
	assert.Contains(t, rr.Body.String(), "<MaxMessageLengthBytes>65536</MaxMessageLengthBytes>")

	rr = d.do(t, http.MethodPut, PutBucketCors, []byte("<CORSConfiguration>"))
	assert.Equal(t, http.StatusBadRequest, rr.Code)
	assert.Contains(t, rr.Body.String(), "<Code>MalformedXML</Code>")
}

func md5Sum(b []byte) []byte {
	sum := md5.Sum(b)
	return sum[:]
}

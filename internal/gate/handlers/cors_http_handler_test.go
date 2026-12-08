package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func cacheWithRules(bucket string, rec *corsRecord) *BucketCache {
	cache := NewBucketCache(nil)
	cache.cors.store(bucket, rec)
	return cache
}

func preflightReq(ctx context.Context, target string, headers map[string]string) *http.Request {
	req := httptest.NewRequest(http.MethodOptions, target, nil).WithContext(ctx)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return req
}

func TestPreflightRefusals(t *testing.T) {
	bucketOnly := WithBucket(context.Background(), model.Bucket{Name: "b"})
	object := WithObject(bucketOnly, model.Object{Bucket: model.Bucket{Name: "b"}, Key: "k"})
	withOrigin := map[string]string{"Origin": originA, "Access-Control-Request-Method": "POST"}

	for _, tc := range []struct {
		name    string
		ctx     context.Context
		headers map[string]string
		rec     *corsRecord
		status  int
		want    []string
	}{
		{"no origin", bucketOnly, nil, &corsRecord{Rules: captureRules}, http.StatusBadRequest,
			[]string{"<Code>BadRequest</Code>"}},
		{"lower-case method", bucketOnly, map[string]string{"Origin": originA, "Access-Control-Request-Method": "get"}, nil,
			http.StatusBadRequest, []string{"Invalid Access-Control-Request-Method: get"}},
		{"no bucket", context.Background(), withOrigin, nil, http.StatusBadRequest, []string{"<Code>BadRequest</Code>"}},
		{"no rules", bucketOnly, withOrigin, nil, http.StatusForbidden,
			[]string{corsNotEnabled, "<Method>POST</Method>", "<ResourceType>BUCKET</ResourceType>"}},
		{"bucket, no match", bucketOnly, withOrigin, &corsRecord{Rules: captureRules}, http.StatusForbidden,
			[]string{"<ResourceType>BUCKET</ResourceType>"}},
		{"object, no match", object, withOrigin, &corsRecord{Rules: captureRules}, http.StatusForbidden,
			[]string{"<ResourceType>OBJECT</ResourceType>"}},
		{"no request method", bucketOnly, map[string]string{"Origin": originA}, &corsRecord{Rules: captureRules},
			http.StatusForbidden, []string{"<Method>OPTIONS</Method>"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			PreflightCORS(newFakeMeta(), cacheWithRules("b", tc.rec)).ServeHTTP(rr, preflightReq(tc.ctx, "/b/k", tc.headers))
			assert.Equal(t, tc.status, rr.Code)
			for _, w := range tc.want {
				assert.Contains(t, rr.Body.String(), w)
			}
			assert.Empty(t, rr.Header().Get("Access-Control-Allow-Origin"))
		})
	}
}

func TestPreflightMatch(t *testing.T) {
	ctx := WithBucket(context.Background(), model.Bucket{Name: "b"})
	rr := httptest.NewRecorder()
	PreflightCORS(newFakeMeta(), cacheWithRules("b", &corsRecord{Rules: captureRules})).ServeHTTP(rr,
		preflightReq(ctx, "/b", map[string]string{"Origin": originA, "Access-Control-Request-Method": "PUT"}))
	assert.Equal(t, http.StatusOK, rr.Code)
	assert.Equal(t, originA, rr.Header().Get("Access-Control-Allow-Origin"))
}

// A store that cannot be read is not "no rules": the browser is told to retry
// rather than that the bucket refuses it.
func TestPreflightWhenTheStoreIsUnreachable(t *testing.T) {
	ctx := WithBucket(context.Background(), model.Bucket{Name: "b"})
	rr := httptest.NewRecorder()
	PreflightCORS(unreachableMeta{newFakeMeta()}, NewBucketCache(nil)).ServeHTTP(rr,
		preflightReq(ctx, "/b", map[string]string{"Origin": originA, "Access-Control-Request-Method": "GET"}))
	assert.Equal(t, http.StatusServiceUnavailable, rr.Code)
}

// serveWithCORS runs next behind the CORS wrapper for a GET with a matching
// Origin on bucket b.
func serveWithCORS(t *testing.T, mc MetaClient, cache *BucketCache, next http.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/b/k", nil).
		WithContext(WithBucket(context.Background(), model.Bucket{Name: "b"}))
	req.Header.Set("Origin", originA)
	rr := httptest.NewRecorder()
	CORSResponses(mc, cache)(next).ServeHTTP(rr, req)
	return rr
}

func TestCORSResponseHeaders(t *testing.T) {
	created := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	bound := &corsRecord{BucketCreated: created, Rules: captureRules}

	t.Run("on a body written without a status", func(t *testing.T) {
		rr := serveWithCORS(t, newFakeMeta(), cacheWithRules("b", bound), func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("x"))
		})
		assert.Equal(t, originA, rr.Header().Get("Access-Control-Allow-Origin"))
	})

	t.Run("not on an informational status", func(t *testing.T) {
		var early http.Header
		serveWithCORS(t, newFakeMeta(), cacheWithRules("b", bound), func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusContinue)
			early = w.Header().Clone()
			w.WriteHeader(http.StatusOK)
		})
		assert.Empty(t, early.Get("Access-Control-Allow-Origin"))
	})

	t.Run("on the bucket the rules were written for", func(t *testing.T) {
		rr := serveWithCORS(t, newFakeMeta(), cacheWithRules("b", bound), func(w http.ResponseWriter, r *http.Request) {
			NoteResolvedBucket(r.Context(), &model.BucketMetadata{Name: "b", CreationDate: created})
			w.WriteHeader(http.StatusOK)
		})
		assert.Equal(t, originA, rr.Header().Get("Access-Control-Allow-Origin"))
	})

	t.Run("not on a later bucket of the same name", func(t *testing.T) {
		cache := cacheWithRules("b", bound)
		rr := serveWithCORS(t, newFakeMeta(), cache, func(w http.ResponseWriter, r *http.Request) {
			NoteResolvedBucket(r.Context(), &model.BucketMetadata{Name: "b", CreationDate: created.Add(time.Hour)})
			w.WriteHeader(http.StatusOK)
		})
		assert.Empty(t, rr.Header().Get("Access-Control-Allow-Origin"))
		_, cached := cache.cors.get("b")
		assert.False(t, cached, "the stale rules are dropped so the next request reads them again")
	})

	t.Run("not when the bucket is gone", func(t *testing.T) {
		cache := cacheWithRules("b", bound)
		rr := serveWithCORS(t, newFakeMeta(), cache, func(w http.ResponseWriter, r *http.Request) {
			NoteResolvedBucket(r.Context(), nil)
			w.WriteHeader(http.StatusNotFound)
		})
		assert.Empty(t, rr.Header().Get("Access-Control-Allow-Origin"))
	})

	t.Run("not when the rules cannot be read", func(t *testing.T) {
		rr := serveWithCORS(t, unreachableMeta{newFakeMeta()}, NewBucketCache(nil), func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		require.Equal(t, http.StatusOK, rr.Code)
		assert.Empty(t, rr.Header().Get("Access-Control-Allow-Origin"))
	})
}

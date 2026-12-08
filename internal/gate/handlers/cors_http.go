package handlers

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/mulgadc/predastore/internal/gate/model"
)

const (
	corsNotEnabled = "CORSResponse: CORS is not enabled for this bucket."
	corsNotAllowed = "CORSResponse: This CORS request is not allowed. This is usually because the evalution of Origin, " +
		"request method / Access-Control-Request-Method or Access-Control-Request-Headers are not whitelisted by the resource's CORS spec."
)

// PreflightCORS answers OPTIONS on a bucket or object as S3 does. A preflight
// carries no credentials, so it reads only the CORS rules: never the bucket
// record, and never anything the rules do not already say.
//
// A bucket that does not exist answers as one with no rules. S3 says "Bucket
// not found", which would cost a bucket read on every preflight.
func PreflightCORS(mc MetaClient, cache *BucketCache) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		origin := r.Header.Get("Origin")
		if origin == "" {
			WriteS3Error(w, r, http.StatusBadRequest, string(model.ErrBadRequest),
				"Insufficient information. Origin request header needed.")
			return
		}
		method := r.Header.Get("Access-Control-Request-Method")
		if method != strings.ToUpper(method) {
			WriteS3Error(w, r, http.StatusBadRequest, string(model.ErrBadRequest),
				"Invalid Access-Control-Request-Method: "+method)
			return
		}

		bucket, ok := BucketFrom(ctx)
		if !ok {
			WriteS3Error(w, r, http.StatusBadRequest, string(model.ErrBadRequest), "A preflight must name a bucket")
			return
		}
		rec, err := cache.cors.lookup(ctx, mc, bucket.Name)
		if err != nil {
			slog.WarnContext(ctx, "CORS rules not read for a preflight", "bucket", bucket.Name, "error", err)
			WriteS3Error(w, r, http.StatusServiceUnavailable, "ServiceUnavailable", "Please reduce your request rate.")
			return
		}

		refused := S3Error{Code: "AccessForbidden", Method: method, ResourceType: "BUCKET"}
		if method == "" {
			refused.Method = http.MethodOptions
		}
		if rec == nil {
			refused.Message = corsNotEnabled
			writeS3ErrorBody(w, r, http.StatusForbidden, refused)
			return
		}

		requested := corsRequestHeaders(r.Header)
		if method != "" {
			if match, ok := matchRule(rec.Rules, origin, method, requested); ok {
				setCORSHeaders(w.Header(), match, origin, requested, true)
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		if _, isObject := ObjectFrom(ctx); isObject {
			refused.ResourceType = "OBJECT"
		}
		refused.Message = corsNotAllowed
		writeS3ErrorBody(w, r, http.StatusForbidden, refused)
	})
}

// corsResolution is where authentication leaves the bucket record it resolved,
// for the CORS response wrapper that runs outside it. Resolved with no record
// means the bucket does not exist.
type corsResolution struct {
	resolved bool
	bucket   *model.BucketMetadata
}

type corsResolutionKey struct{}

// NoteResolvedBucket tells the CORS response wrapper which bucket record the
// request was resolved against, so rules written for an earlier bucket of the
// same name are not applied to it. It does nothing outside the wrapper.
func NoteResolvedBucket(ctx context.Context, bucket *model.BucketMetadata) {
	if res, ok := ctx.Value(corsResolutionKey{}).(*corsResolution); ok {
		res.resolved, res.bucket = true, bucket
	}
}

// CORSResponses adds the Access-Control-* headers to every response to a
// request whose Origin and method a bucket rule allows, whatever the request's
// outcome or its caller, as S3 does. A request without Origin does no lookup.
//
// The headers grant nothing: a browser still has to authenticate the request,
// and they only let a page read a response it was able to ask for.
func CORSResponses(mc MetaClient, cache *BucketCache) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			bucket, ok := BucketFrom(r.Context())
			if origin == "" || !ok {
				next.ServeHTTP(w, r)
				return
			}
			rec, err := cache.cors.lookup(r.Context(), mc, bucket.Name)
			if err != nil {
				slog.WarnContext(r.Context(), "CORS rules not read; answering without CORS headers",
					"bucket", bucket.Name, "error", err)
			}
			if rec == nil {
				next.ServeHTTP(w, r)
				return
			}
			match, ok := matchRule(rec.Rules, origin, r.Method, nil)
			if !ok {
				next.ServeHTTP(w, r)
				return
			}

			res := &corsResolution{}
			cw := &corsWriter{ResponseWriter: w, apply: func(h http.Header) {
				if res.resolved && !rec.boundTo(res.bucket) {
					if res.bucket != nil {
						cache.cors.drop(bucket.Name)
					}
					return
				}
				setCORSHeaders(h, match, origin, nil, false)
			}}
			next.ServeHTTP(cw, r.WithContext(context.WithValue(r.Context(), corsResolutionKey{}, res)))
		})
	}
}

// corsWriter adds the CORS headers when the response status is written.
type corsWriter struct {
	http.ResponseWriter

	apply   func(http.Header)
	applied bool
}

func (w *corsWriter) WriteHeader(code int) {
	if code >= http.StatusOK {
		w.applyOnce()
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *corsWriter) Write(p []byte) (int, error) {
	w.applyOnce()
	return w.ResponseWriter.Write(p)
}

// Unwrap lets http.ResponseController reach the connection beneath.
func (w *corsWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *corsWriter) applyOnce() {
	if !w.applied {
		w.applied = true
		w.apply(w.Header())
	}
}

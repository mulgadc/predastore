package gate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/mulgadc/bluebottle/pkg/iampolicy"
	"github.com/mulgadc/bluebottle/pkg/otelsetup"
	"github.com/mulgadc/bluebottle/pkg/ratelimit"
	"github.com/mulgadc/bluebottle/pkg/sigv4"
	"github.com/mulgadc/predastore/internal/gate/auth"
	"github.com/mulgadc/predastore/internal/gate/chunked"
	"github.com/mulgadc/predastore/internal/gate/handlers"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/transport"
)

// globalSigningRegion is the region clients sign S3's global operations against,
// independent of the region they are configured for or the endpoint they target.
const globalSigningRegion = "us-east-1"

// requestDeadline bounds the work one request may do, so the gate answers with
// an error naming the fault instead of the connection being reset with no
// explanation logged on either side.
//
// It is a bound on the fixed exchanges, not on object data. A body is bounded
// by progress instead: see bulkBody.
const requestDeadline = 50 * time.Second

// bulkBodyIdle is how long an object body may make no progress before the gate
// abandons it. It matches the blob client's idle timeout, so one stalled
// transfer is bounded the same however far down the write path it stops.
const bulkBodyIdle = 30 * time.Second

type deadlineStopperKey struct{}

// deadlineStopper releases the request deadline. It is carried in the context
// rather than applied per route because the bulk handlers share a method and
// pattern with cheap ones, so which of them is running is not known until
// after routing has picked between them.
type deadlineStopper struct{ stop func() }

// requestDeadlineMiddleware bounds a request by requestDeadline, at the
// context and at the connection, and gives the handler a way to release it.
//
// The timer is separate from the context so it can be stopped without
// cancelling: a bulk handler needs the cancellation, which is how a client
// going away stops the work, and not the deadline.
func requestDeadlineMiddleware(next http.Handler) http.Handler {
	return deadlineMiddleware(requestDeadline, next)
}

func deadlineMiddleware(within time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()

		timer := time.AfterFunc(within, cancel)
		defer timer.Stop()

		rc := http.NewResponseController(w)
		setConnDeadlines(r.Context(), rc, time.Now().Add(within))

		stopper := &deadlineStopper{stop: func() {
			timer.Stop()
			setConnDeadlines(r.Context(), rc, time.Time{})
		}}
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, deadlineStopperKey{}, stopper)))
	})
}

// setConnDeadlines applies a read and write deadline to the connection, or
// clears both when t is zero. A protocol that does not support them is not an
// error: the context bound still applies, and h2 streams are already bounded
// by the server's own limits.
func setConnDeadlines(ctx context.Context, rc *http.ResponseController, t time.Time) {
	setReadDeadline(ctx, rc, t)
	if err := rc.SetWriteDeadline(t); err != nil && !errors.Is(err, http.ErrNotSupported) {
		slog.DebugContext(ctx, "set write deadline", "err", err)
	}
}

// setReadDeadline moves only the read side, so a body that stops arriving can
// be abandoned without disturbing the response the handler still has to write.
func setReadDeadline(ctx context.Context, rc *http.ResponseController, t time.Time) {
	if err := rc.SetReadDeadline(t); err != nil && !errors.Is(err, http.ErrNotSupported) {
		slog.DebugContext(ctx, "set read deadline", "err", err)
	}
}

// bulkBody swaps the request deadline for a progress bound on the handlers
// that move object data, because a total cap cannot express "still sending"
// and a multi-gigabyte transfer is legitimately slow.
//
// The bound has to be here rather than on the blob client's guard: that one
// aborts a stream to a blob node, which cannot interrupt a read blocked on the
// client's own connection. Releasing the cap without replacing it leaves a
// client that stops mid-body holding a goroutine until it disconnects.
//
// Cancellation survives, so a client that disconnects still stops the work,
// and the deadline was in force for everything before the handler ran.
func bulkBody(next http.Handler) http.Handler {
	return bulkBodyWithin(bulkBodyIdle, next)
}

func bulkBodyWithin(idle time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if stopper, ok := r.Context().Value(deadlineStopperKey{}).(*deadlineStopper); ok {
			stopper.stop()
		}

		if r.Body != nil && r.Body != http.NoBody {
			rc := http.NewResponseController(w)
			guard := transport.NewAbortGuard(r.Body, func() {
				setReadDeadline(r.Context(), rc, time.Now())
			}, idle)
			defer guard.Stop()
			r.Body = guardedBody{Reader: guard, Closer: r.Body}
		}

		next.ServeHTTP(w, r)
	})
}

// guardedBody carries the idle bound on reads and leaves Close to the original
// body, so the server keeps owning the connection's lifecycle.
type guardedBody struct {
	io.Reader
	io.Closer
}

// setupMiddleware installs the chain that runs before chi has matched a route,
// so nothing here may read the request's bucket or key. Everything that does is
// registered per route group by setupRoutes.
func (s *Server) setupMiddleware() {
	r := s.router

	r.Use(otelsetup.HTTPMiddleware("predastore"))
	r.Use(requestLog)
	r.Use(requestDeadlineMiddleware)
	// chi's access log duplicates the APM transaction from HTTPMiddleware and
	// is a synchronous per-request write on the hot path; only enable it for
	// explicit debug sessions.
	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		r.Use(middleware.Logger)
	}
	r.Use(middleware.Recoverer)
	r.Use(routeDecodedPath)
}

// routeDecodedPath routes on the decoded path that names an S3 key, not the
// RawPath chi would pick, less one trailing slash. r.URL is left untouched, so
// SigV4 still canonicalises the exact URI the client signed.
func routeDecodedPath(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rctx := chi.RouteContext(r.Context()); rctx != nil {
			path := r.URL.Path
			if len(path) > 1 && strings.HasSuffix(path, "/") {
				path = path[:len(path)-1]
			}
			rctx.RoutePath = path
		}
		next.ServeHTTP(w, r)
	})
}

// throttleMiddleware limits requests per account and action, or returns nil
// when throttling is disabled. It is registered after the resource resolvers,
// which is what lets the action key name the operation being throttled.
func (s *Server) throttleMiddleware() func(http.Handler) http.Handler {
	if s.throttler == nil {
		return nil
	}
	return s.throttler.Middleware(
		[]ratelimit.KeyFunc{
			func(r *http.Request) (string, error) {
				acct := auth.AccountID(r.Context())
				if acct == "" {
					return "", fmt.Errorf("account-id missing from request context")
				}
				return acct, nil
			},
			func(r *http.Request) (string, error) {
				bucket, key := requestBucketKey(r.Context())
				return s3Action(r, bucket, key), nil
			},
		},
		func(w http.ResponseWriter, r *http.Request) {
			handlers.WriteS3Error(w, r, http.StatusServiceUnavailable, "SlowDown",
				"Please reduce your request rate.")
		},
	)
}

// accountActive reports whether accountID may proceed and writes the refusal when it may
// not. A provider without account directory access has nothing to ask.
func (s *Server) accountActive(w http.ResponseWriter, r *http.Request, accountID string, owner bool) bool {
	gate, ok := s.credProv.(auth.AccountGate)
	if !ok {
		return true
	}
	if err := gate.CheckAccountActive(r.Context(), accountID); err != nil {
		slog.WarnContext(r.Context(), "Account gate refused request", "accountID", accountID, "owner", owner, "error", err)
		handlers.RespondAccountGateError(w, r, err, owner)
		return false
	}
	return true
}

// publicOwnerActive gates the owner of a public bucket for an unsigned request.
func (s *Server) publicOwnerActive(w http.ResponseWriter, r *http.Request, bucket string) bool {
	meta, err := handlers.ResolveBucketMetadata(r.Context(), s.cfg.Meta, s.handlerCfg, bucket)
	if err != nil {
		slog.ErrorContext(r.Context(), "Failed to resolve bucket metadata for public owner check",
			"bucket", bucket, "error", err)
		handlers.WriteS3Error(w, r, http.StatusInternalServerError, "InternalError",
			"An internal error occurred")
		return false
	}
	if meta == nil || meta.AccountID == "" {
		return true
	}
	return s.accountActive(w, r, meta.AccountID, true)
}

// sigV4AuthMiddleware authenticates and authorizes incoming S3 requests:
// public-bucket short-circuit, SigV4 verify, IAM policy eval, and
// cross-account bucket-ownership check.
//
// It authorizes the resource the route resolved, never a re-parse of the URL,
// so the subject it checks and the one the handler acts on cannot diverge.
func (s *Server) sigV4AuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method := r.Method
		bucket, key := requestBucketKey(r.Context())

		action := s3Action(r, bucket, key)
		publicBucketAccess := s.cfg.validatePublicBucketPermission(method, action, bucket)
		authorityRequested := method == http.MethodGet && action == "s3:ListBucket" && r.Header.Get(handlers.MapHeadReadModeHeader) != ""
		restoreTransferEncoding(r)
		// Parse recognizes both header-authed and presigned requests; only a request with
		// neither returns ErrMissingAuthentication.
		sig, err := sigv4.Parse(r)
		if err != nil {
			// Unsigned: fall back to public-bucket access rather than a parse error.
			if errors.Is(err, sigv4.ErrMissingAuthentication) {
				if authorityRequested {
					handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Map-head lookup requires a signed request")
					return
				}
				if publicBucketAccess == nil {
					// A public grant must not keep a closed account's data reachable.
					if !s.publicOwnerActive(w, r, bucket) {
						return
					}
					// An endpoint policy holds an anonymous caller too, who carries
					// no principal keys, so one naming a principal grants it nothing.
					endpoint, _ := endpointFrom(r.Context())
					if !endpoint.permits(r.Context(), action, s3Resource(bucket, key), conditionKeys(r, action, &auth.CredentialResult{})) {
						handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
						return
					}
					next.ServeHTTP(w, r)
					return
				}
				handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
				return
			}
			handlers.RespondSigV4Error(w, r, "", err, nil)
			return
		}

		accessKey := sig.Credential.AccessKeyID
		credResult, err := s.credProv.LookupCredentials(accessKey)
		if err != nil {
			handlers.RespondSigV4Error(w, r, accessKey, nil, err)
			return
		}

		// Regional operations must carry the endpoint's own region, as AWS enforces.
		expectedRegion := s.cfg.Region

		// ListBuckets is the only global operation served here, and clients sign it against
		// us-east-1 whatever region they are configured for. Some SDKs sign it with the
		// configured region instead, so accept either rather than pinning to us-east-1.
		if bucket == "" && sig.Credential.Region == globalSigningRegion {
			expectedRegion = globalSigningRegion
		}

		verified, err := sig.Verify(credResult.SecretAccessKey, expectedRegion, "s3")
		if err != nil {
			handlers.RespondSigV4Error(w, r, accessKey, err, nil)
			return
		}

		if authorityRequested {
			if _, signed := verified.Canonical.SignedHeaders[strings.ToLower(handlers.MapHeadReadModeHeader)]; !signed {
				handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Map-head mode header must be signed")
				return
			}
		}

		resource := s3Resource(bucket, key)
		// The endpoint policy is a second gate on every request through an endpoint,
		// a service account's included, as AWS applies it to every principal. The
		// zero identity, off an endpoint, permits everything.
		endpoint, _ := endpointFrom(r.Context())
		keys := conditionKeys(r, action, credResult)
		// The batch delete names its keys in the body, which is not read here,
		// so the handler authorizes each key through this instead.
		authorize := handlers.ObjectAuthorizer(func(objectAction, objectKey string) bool {
			return endpoint.permits(r.Context(), objectAction, s3Resource(bucket, objectKey), keys)
		})

		// Only protected control-plane accounts skip admission; any other account,
		// including one selected by a configured credential, must be ACTIVE.
		if (!credResult.SkipPolicyCheck || !auth.ProtectedAccount(credResult.AccountID)) &&
			!s.accountActive(w, r, credResult.AccountID, false) {
			return
		}

		// IAM policy evaluation (NATS-sourced credentials only). Config-defined service
		// accounts (SkipPolicyCheck) belong to no tenant account and bypass the account
		// gate as they bypass policy, so platform work such as teardown is never refused.
		if !credResult.SkipPolicyCheck {
			if action == "" {
				slog.WarnContext(r.Context(), "Unsupported HTTP method for S3 action mapping",
					"method", method, "path", r.URL.Path, "remoteAddr", handlers.ClientAddr(r))
				handlers.WriteS3Error(w, r, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed")
				return
			}
			if len(credResult.PolicyDocuments) == 0 {
				slog.DebugContext(r.Context(), "No policies resolved for user, implicit deny",
					"accessKeyID", accessKey, "accountID", credResult.AccountID)
			}
			authorize = func(objectAction, objectKey string) bool {
				objectResource := s3Resource(bucket, objectKey)
				if iampolicy.EvaluateWithKeys(objectAction, objectResource, credResult.PolicyDocuments, keys) != iampolicy.Allow {
					slog.DebugContext(r.Context(), "S3 access denied by policy",
						"action", objectAction, "resource", objectResource, "accessKeyID", accessKey)
					return false
				}
				return endpoint.permits(r.Context(), objectAction, objectResource, keys)
			}
			if !isBulkDelete(r, key) && iampolicy.EvaluateWithKeys(action, resource, credResult.PolicyDocuments, keys) == iampolicy.Deny {
				slog.DebugContext(r.Context(), "S3 access denied by policy",
					"action", action, "resource", resource,
					"accessKeyID", accessKey, "policyCount", len(credResult.PolicyDocuments))
				handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
				return
			}
		}
		if !isBulkDelete(r, key) && !endpoint.permits(r.Context(), action, resource, keys) {
			handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
			return
		}

		// Bucket-ownership check (default-deny on cross-account access).
		// Runs after IAM evaluation so explicit IAM denies still short-circuit.
		// Skipped for ListAllMyBuckets (no bucket component, already account-scoped)
		// and CreateBucket (no existing owner). A sub-resource query on a bare
		// bucket (?policy, ?acl, ?versioning, ...) is NOT CreateBucket and must
		// stay subject to the cross-account check.
		isCreateBucket := method == http.MethodPut && bucket != "" && key == "" && r.URL.RawQuery == ""
		var authorizedBucket *model.BucketMetadata
		if bucket != "" && !isCreateBucket {
			meta, err := handlers.ResolveBucketMetadata(r.Context(), s.cfg.Meta, s.handlerCfg, bucket)
			if err != nil {
				slog.ErrorContext(r.Context(), "Failed to resolve bucket metadata for ownership check",
					"bucket", bucket, "error", err, "accessKeyID", accessKey)
				handlers.WriteS3Error(w, r, http.StatusInternalServerError, "InternalError",
					"An internal error occurred")
				return
			}
			handlers.NoteResolvedBucket(r.Context(), meta)
			// Unknown bucket — let the route handler return NoSuchBucket so
			// existence is reported consistently with non-authenticated paths.
			if meta != nil && !bucketAccessAllowed(method, action, credResult.AccountID, meta, credResult.SkipPolicyCheck) {
				slog.WarnContext(r.Context(), "Cross-account bucket access denied",
					"accessKeyID", accessKey,
					"callerAccountID", credResult.AccountID,
					"bucketAccountID", meta.AccountID,
					"bucket", bucket,
					"action", action,
					"resource", resource)
				handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
				return
			}
			// A grant from a bucket policy or the public flag must not keep a suspended or
			// terminating account's data reachable, so its owner is gated too. A request
			// refused above never learns the owner's state.
			if meta != nil && !credResult.SkipPolicyCheck && meta.AccountID != "" && meta.AccountID != credResult.AccountID &&
				!s.accountActive(w, r, meta.AccountID, true) {
				return
			}
			authorizedBucket = meta
		}

		if key != "" && !s.copySourceReadable(w, r, credResult, endpoint, keys) {
			return
		}
		if key != "" && !ifMatchReadable(w, r, credResult, endpoint, keys, bucket, key) {
			return
		}

		ctx := context.WithValue(r.Context(), auth.ContextKeyAccessKeyID, accessKey)
		ctx = context.WithValue(ctx, auth.ContextKeyAccountID, credResult.AccountID)
		ctx = context.WithValue(ctx, auth.ContextKeyServiceAccount, credResult.SkipPolicyCheck)
		ctx = handlers.WithSignedPayload(ctx, signedPayload(verified))
		ctx = handlers.WithObjectAuthorizer(ctx, authorize)
		ctx = handlers.WithAuthorizedBucket(ctx, authorizedBucket)
		// The transaction span opens before authentication, so the account it
		// resolved to can only be named here. One cluster serves many accounts
		// and S3 is where a tenant's data lives, so an unattributed request is
		// one nobody can be asked about.
		annotateSpanAccount(ctx, credResult.AccountID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// copySourceReadable authorizes the source a CopyObject or UploadPartCopy reads,
// as AWS does: s3:GetObject, or s3:GetObjectVersion for a named version, under
// identity policy, the source bucket's ownership and the endpoint policy.
func (s *Server) copySourceReadable(w http.ResponseWriter, r *http.Request, cred *auth.CredentialResult,
	endpoint endpointIdentity, keys iampolicy.ConditionKeys) bool {
	raw := r.Header.Get("X-Amz-Copy-Source")
	if r.Method != http.MethodPut || raw == "" {
		return true
	}
	// The handler parses the same header and refuses a malformed one.
	bucket, key, versionID, err := handlers.ParseCopySource(raw)
	if err != nil {
		return true
	}
	action := "s3:GetObject"
	if versionID != "" {
		action = "s3:GetObjectVersion"
	}
	resource := s3Resource(bucket, key)
	if !cred.SkipPolicyCheck && iampolicy.EvaluateWithKeys(action, resource, cred.PolicyDocuments, keys) != iampolicy.Allow {
		slog.DebugContext(r.Context(), "S3 copy source denied by policy",
			"action", action, "resource", resource, "accountID", cred.AccountID)
		handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
		return false
	}
	if !endpoint.permits(r.Context(), action, resource, keys) {
		handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
		return false
	}
	meta, err := handlers.ResolveBucketMetadata(r.Context(), s.cfg.Meta, s.handlerCfg, bucket)
	if err != nil {
		slog.ErrorContext(r.Context(), "Failed to resolve copy source bucket metadata", "bucket", bucket, "error", err)
		handlers.WriteS3Error(w, r, http.StatusInternalServerError, "InternalError", "An internal error occurred")
		return false
	}
	// An unknown source bucket is left to the handler, which answers NoSuchBucket.
	if meta == nil {
		return true
	}
	if !bucketAccessAllowed(http.MethodGet, action, cred.AccountID, meta, cred.SkipPolicyCheck) {
		slog.WarnContext(r.Context(), "Cross-account copy source denied",
			"callerAccountID", cred.AccountID, "bucketAccountID", meta.AccountID, "bucket", bucket)
		handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
		return false
	}
	return cred.SkipPolicyCheck || meta.AccountID == "" || meta.AccountID == cred.AccountID ||
		s.accountActive(w, r, meta.AccountID, true)
}

// ifMatchReadable authorizes the read an If-Match PutObject reveals, as AWS
// does: s3:GetObject on the destination, under identity and endpoint policy.
// It runs before the handler, so a refusal shows nothing of the key.
func ifMatchReadable(w http.ResponseWriter, r *http.Request, cred *auth.CredentialResult,
	endpoint endpointIdentity, keys iampolicy.ConditionKeys, bucket, key string) bool {
	if !needsIfMatchRead(r) {
		return true
	}
	const action = "s3:GetObject"
	resource := s3Resource(bucket, key)
	if !cred.SkipPolicyCheck && iampolicy.EvaluateWithKeys(action, resource, cred.PolicyDocuments, keys) != iampolicy.Allow {
		slog.DebugContext(r.Context(), "S3 If-Match read denied by policy",
			"action", action, "resource", resource, "accountID", cred.AccountID)
		handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
		return false
	}
	if !endpoint.permits(r.Context(), action, resource, keys) {
		handlers.WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
		return false
	}
	return true
}

// restoreTransferEncoding puts back the Transfer-Encoding header net/http moves
// into r.TransferEncoding, since clients may sign it and SigV4 canonicalises headers.
// The server has already undone the framing, so nothing downstream acts on it.
func restoreTransferEncoding(r *http.Request) {
	if len(r.TransferEncoding) == 0 || r.Header.Get("Transfer-Encoding") != "" {
		return
	}
	r.Header.Set("Transfer-Encoding", strings.Join(r.TransferEncoding, ","))
}

// signedPayload is what the write path needs to decode and authenticate a body:
// the sentinel the client signed, and for a signed streaming upload the seed of
// its chunk signature chain.
//
// Only the chain's inputs are carried, never the verified request itself. The
// write path continues one chain; it has no business re-signing anything.
func signedPayload(v *sigv4.VerifiedRequest) handlers.SignedPayload {
	p := handlers.SignedPayload{Signed: true, Mode: v.Canonical.PayloadMode}
	if p.Mode != sigv4.StreamingSigned && p.Mode != sigv4.StreamingSignedTrailer {
		return p
	}
	scope := strings.Join([]string{
		v.Credential.Date, v.Credential.Region, v.Credential.Service, sigv4.AmzScopeTerminator,
	}, "/")
	p.Chain = chunked.NewChain(
		v.SigningKey, v.Signature, scope, v.Timestamp.UTC().Format(sigv4.AmzTimeFormat),
	)
	return p
}

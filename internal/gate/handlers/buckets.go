package handlers

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
)

// BucketCache is the gate's view of which buckets exist without a state
// round-trip: the config-defined set at startup, plus buckets created since.
// The handlers and the auth middleware share one instance, so a bucket created
// by a request is visible to the next request's ownership check.
type BucketCache struct {
	// mu guards entries and versioning. Both are written by a request handler
	// -- CreateBucket, DeleteBucket, an object write -- while other requests
	// read them concurrently.
	mu      sync.RWMutex
	entries []BucketConfig
	// declared names the buckets that came from config rather than from a
	// CreateBucket. It is written once and never added to, so it stays the
	// answer to "is this part of the deployment" as entries grows, and needs
	// no lock.
	declared map[string]bool

	versioning map[string]versioningEntry

	// cors is the CORS rule cache. It is a separate type under its own lock,
	// and is held here only so every handler that needs it can reach it.
	cors *corsCache
}

// NewBucketCache seeds the cache from the config-defined buckets.
func NewBucketCache(configured []BucketConfig) *BucketCache {
	declared := make(map[string]bool, len(configured))
	for _, b := range configured {
		declared[b.Name] = true
	}
	return &BucketCache{
		entries:    append([]BucketConfig(nil), configured...),
		declared:   declared,
		versioning: map[string]versioningEntry{},
		cors:       newCORSCache(),
	}
}

// isDeclared reports whether the bucket came from config. Those hold the
// deployment's own state — the object store spinifex keeps volume metadata,
// AMIs and key material in — and are shared by every account, so no request
// may delete one however privileged the caller is.
func (c *BucketCache) isDeclared(bucket string) bool {
	return c.declared[bucket]
}

// find returns the cached entry for a bucket.
func (c *BucketCache) find(bucket string) (BucketConfig, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, b := range c.entries {
		if b.Name == bucket {
			return b, true
		}
	}
	return BucketConfig{}, false
}

// add makes a freshly created bucket available without waiting for a state read.
func (c *BucketCache) add(name, region, accountID string, public bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = append(c.entries, BucketConfig{
		Name:      name,
		Region:    region,
		Public:    public,
		AccountID: accountID,
	})
}

// remove drops a deleted bucket from the cache.
func (c *BucketCache) remove(name string) {
	c.mu.Lock()
	kept := make([]BucketConfig, 0, len(c.entries))
	for _, b := range c.entries {
		if b.Name != name {
			kept = append(kept, b)
		}
	}
	c.entries = kept
	delete(c.versioning, name)
	c.mu.Unlock()
	c.cors.drop(name)
}

// versioningTTL bounds how long a gate may act on a versioning status another
// gate could have changed since.
//
// Some bound is needed because the status is read on every object request and
// the read is a synchronous state round-trip -- the same cost this cache exists
// to keep off the request path for bucket existence. The bound is short because
// the stale answer that matters is "never versioned": a gate holding it writes
// through the unversioned path and releases the generation it replaced, so the
// previous copy is gone. S3 documents its own propagation delay here and asks
// for fifteen minutes after enabling versioning before writing; five seconds is
// the same hazard, two orders of magnitude smaller.
const versioningTTL = 5 * time.Second

// versioningEntry is one cached status and the instant it stops being usable.
type versioningEntry struct {
	status string
	expiry time.Time
}

// cachedVersioning returns a bucket's versioning status if it was read recently
// enough to still be acted on.
func (c *BucketCache) cachedVersioning(bucket string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	entry, ok := c.versioning[bucket]
	if !ok || time.Now().After(entry.expiry) {
		return "", false
	}
	return entry.status, true
}

// rememberVersioning records a status just read from, or just written to, state.
func (c *BucketCache) rememberVersioning(bucket, status string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.versioning[bucket] = versioningEntry{status: status, expiry: time.Now().Add(versioningTTL)}
}

// lookupBucket resolves a bucket the way HeadBucket does: the cache first
// (config-defined buckets are static and known at startup), then global state
// for buckets created at runtime. Returns NoSuchBucket when neither knows it.
func lookupBucket(ctx context.Context, mc MetaClient, cache *BucketCache, bucket string) (*model.BucketMetadata, error) {
	if b, ok := cache.find(bucket); ok {
		return &model.BucketMetadata{Name: b.Name, Region: b.Region, AccountID: b.AccountID, Public: b.Public}, nil
	}

	data, err := metaGet(ctx, mc, model.TableBuckets, bucket)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			return nil, model.ErrNoSuchBucketError.WithResource(bucket)
		}
		return nil, model.NewS3Error(model.ErrInternalError, err.Error(), 500)
	}
	if len(data) == 0 {
		return nil, model.ErrNoSuchBucketError.WithResource(bucket)
	}

	var metadata model.BucketMetadata
	//nolint:gosec // G709: the input is state this gate wrote, not client data.
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&metadata); err != nil {
		return nil, model.NewS3Error(model.ErrInternalError, "failed to decode bucket metadata: "+err.Error(), 500)
	}
	return &metadata, nil
}

// requireBucket rejects an object operation against a bucket that does not
// exist, so a write never lands under a bucket no listing would show.
func requireBucket(ctx context.Context, mc MetaClient, cache *BucketCache, bucket string) error {
	_, err := lookupBucket(ctx, mc, cache, bucket)
	return err
}

// bucketExists reports whether a bucket exists and who owns it. Global state is
// authoritative because it is the only source carrying an owner; config-defined
// buckets exist but have no owner recorded.
func bucketExists(ctx context.Context, mc MetaClient, cache *BucketCache, bucket string) (exists bool, ownerID string, err error) {
	data, err := metaGet(ctx, mc, model.TableBuckets, bucket)
	if err != nil {
		if !errors.Is(err, meta.ErrNotFound) {
			return false, "", err
		}
		// Not found in global state, check the cached buckets below.
	} else if len(data) > 0 {
		var metadata model.BucketMetadata
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&metadata); err != nil {
			return false, "", err
		}
		return true, metadata.OwnerID, nil
	}

	if _, ok := cache.find(bucket); ok {
		return true, "", nil
	}

	return false, "", nil
}

// ExpectedBucketOwnerHeader names the account a caller believes owns the
// bucket it is addressing. The server applies it, which is what makes it a
// precondition rather than a check the caller performs and then races.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
const ExpectedBucketOwnerHeader = "X-Amz-Expected-Bucket-Owner"

// ExpectedSourceBucketOwnerHeader is the same assertion about a copy's source.
const ExpectedSourceBucketOwnerHeader = "X-Amz-Source-Expected-Bucket-Owner"

// requireExpectedBucketOwner refuses a request whose expected owner is not the
// bucket's account. An absent header asserts nothing, so every caller that
// does not send one is unaffected.
//
// The owner comes from a leader read rather than the config cache or whichever
// replica answers first: the caller is asserting against the bucket as it is
// now, and the cache carries no owner at all. A read that cannot be answered
// refuses the request, because an unproven precondition on a destructive call
// is not a satisfied one.
func requireExpectedBucketOwner(ctx context.Context, mc MetaClient, cache *BucketCache, r *http.Request, bucket string) error {
	return requireBucketOwnedBy(ctx, mc, cache, r.Header.Get(ExpectedBucketOwnerHeader), bucket)
}

// requireExpectedSourceOwner holds a copy's source bucket to
// x-amz-source-expected-bucket-owner, as the destination is held to its own.
func requireExpectedSourceOwner(ctx context.Context, mc MetaClient, cache *BucketCache, r *http.Request, bucket string) error {
	return requireBucketOwnedBy(ctx, mc, cache, r.Header.Get(ExpectedSourceBucketOwnerHeader), bucket)
}

func requireBucketOwnedBy(ctx context.Context, mc MetaClient, cache *BucketCache, want, bucket string) error {
	if want == "" {
		return nil
	}

	data, err := metaLeaderGet(ctx, mc, model.TableBuckets, bucket)
	switch {
	case err == nil && len(data) > 0:
	case err == nil, errors.Is(err, meta.ErrNotFound):
		// A config-declared bucket exists with no owner recorded, so no
		// expected owner can match one. Refusing is the safe direction, and
		// nothing addresses a platform bucket with this header: an owner-scoped
		// listing never returns one.
		//
		// Only the declared set counts. The cache also holds buckets created at
		// runtime, and a delete removes the entry on the serving gate alone, so
		// find would answer AccessDenied on another gate for a tenant bucket
		// that is simply gone.
		if cache.isDeclared(bucket) {
			return model.ErrAccessDeniedError.WithResource(bucket)
		}
		return model.ErrNoSuchBucketError.WithResource(bucket)
	default:
		return model.NewS3Error(model.ErrInternalError, "cannot confirm the bucket owner: "+err.Error(), 500)
	}

	var metadata model.BucketMetadata
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&metadata); err != nil { //nolint:gosec // G709: the input is state this gate wrote, not client data.
		return model.NewS3Error(model.ErrInternalError, "failed to decode bucket metadata: "+err.Error(), 500)
	}

	if metadata.AccountID != want {
		// The supplied value is not logged. A caller controls it, and a header
		// filled in by mistake can carry a credential.
		slog.WarnContext(ctx, "Expected bucket owner did not match",
			"bucket", bucket, "bucketAccountID", metadata.AccountID)
		return model.ErrAccessDeniedError.WithResource(bucket)
	}
	return nil
}

// getBucketMetadata reads a bucket's metadata straight from global state,
// bypassing the config cache. A typed sentinel rather than substring matching:
// a transient state error whose message coincidentally contained "not found"
// would otherwise be converted into NoSuchBucket and short-circuit the
// bucket-ownership check via the config fallback.
func getBucketMetadata(ctx context.Context, mc MetaClient, bucket string) (*model.BucketMetadata, error) {
	data, err := metaGet(ctx, mc, model.TableBuckets, bucket)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			return nil, model.ErrNoSuchBucketError.WithResource(bucket)
		}
		return nil, err
	}

	if len(data) == 0 {
		return nil, model.ErrNoSuchBucketError.WithResource(bucket)
	}

	var metadata model.BucketMetadata
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&metadata); err != nil {
		return nil, err
	}

	return &metadata, nil
}

// ResolveBucketMetadata returns metadata for the named bucket. Config-defined
// buckets (static, known at startup) are checked first to avoid a synchronous
// state round-trip on every authenticated request. Returns nil with no error
// when the bucket is unknown anywhere — the route handler is responsible for
// returning NoSuchBucket so existence is reported consistently.
//
// The gate's auth middleware calls this for its cross-account ownership
// check, which is why bucket resolution lives with the handlers rather than
// inside one of them.
func ResolveBucketMetadata(ctx context.Context, mc MetaClient, cfg Config, bucket string) (*model.BucketMetadata, error) {
	if b, ok := cfg.Find(bucket); ok {
		return &model.BucketMetadata{
			Name:      b.Name,
			Region:    b.Region,
			AccountID: b.AccountID,
			Public:    b.Public,
		}, nil
	}
	if mc == nil {
		return nil, nil
	}
	meta, err := getBucketMetadata(ctx, mc, bucket)
	if err == nil {
		return meta, nil
	}
	if stateErr, ok := model.IsS3Error(err); ok && stateErr.Code == model.ErrNoSuchBucket {
		return nil, nil
	}
	return nil, err
}

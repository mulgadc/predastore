package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
)

// corsTTL bounds how long a gate applies CORS rules another gate may have
// changed since. A request that carries Origin would otherwise cost a state
// read, and S3 itself documents a delay before a change takes effect.
const corsTTL = versioningTTL

// maxCORSCacheEntries bounds the cache. A preflight is unauthenticated, so the
// names it is asked about are the caller's choice and must not grow memory.
const maxCORSCacheEntries = 10000

// corsRecord is the stored row: the rules, and the creation time of the bucket
// they were written for. A config-declared bucket has no record and is zero.
// It is stored as JSON, which keeps an explicit MaxAgeSeconds of 0.
type corsRecord struct {
	BucketCreated time.Time  `json:"bucketCreated"`
	Rules         []corsRule `json:"rules"`
}

// boundTo reports whether the rules belong to this bucket rather than to an
// earlier bucket of the same name whose row outlived it.
func (rec *corsRecord) boundTo(bucket *model.BucketMetadata) bool {
	return bucket != nil && rec.BucketCreated.Equal(bucket.CreationDate)
}

// corsCache holds each bucket's row, or its absence, for corsTTL. It has its
// own lock so that requests carrying Origin do not contend with bucket and
// versioning updates.
type corsCache struct {
	mu      sync.RWMutex
	entries map[string]corsCacheEntry
	now     func() time.Time
	limit   int
}

type corsCacheEntry struct {
	rec    *corsRecord // nil: the bucket has no row
	expiry time.Time
}

func newCORSCache() *corsCache {
	return &corsCache{entries: map[string]corsCacheEntry{}, now: time.Now, limit: maxCORSCacheEntries}
}

func (c *corsCache) get(bucket string) (*corsRecord, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	entry, ok := c.entries[bucket]
	if !ok || c.now().After(entry.expiry) {
		return nil, false
	}
	return entry.rec, true
}

// store records a row just read or committed. When the cache is full one
// arbitrary entry makes room: no sweep runs on the request path.
func (c *corsCache) store(bucket string, rec *corsRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[bucket]; !ok && len(c.entries) >= c.limit {
		for name := range c.entries {
			delete(c.entries, name)
			break
		}
	}
	// The name can be a slice of a large request line, which a held key would
	// keep alive. An assignment to a present key also replaces the stored key.
	c.entries[strings.Clone(bucket)] = corsCacheEntry{rec: rec, expiry: c.now().Add(corsTTL)}
}

func (c *corsCache) drop(bucket string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, bucket)
}

// lookup returns the bucket's row, or nil when it has none. A failed read is
// not cached, so the next request tries again.
func (c *corsCache) lookup(ctx context.Context, mc MetaClient, bucket string) (*corsRecord, error) {
	if rec, ok := c.get(bucket); ok {
		return rec, nil
	}
	return c.load(ctx, mc, bucket)
}

// load reads the row from state and caches the answer.
func (c *corsCache) load(ctx context.Context, mc MetaClient, bucket string) (*corsRecord, error) {
	rec, _, err := readCORSRecord(ctx, mc, bucket)
	if err != nil {
		return nil, err
	}
	c.store(bucket, rec)
	return rec, nil
}

// readCORSRecord returns the row and its stored bytes, read from the leader:
// another replica can still hold a deleted row, and caching it would apply the
// deleted rules again.
func readCORSRecord(ctx context.Context, mc MetaClient, bucket string) (*corsRecord, []byte, error) {
	data, err := metaLeaderGet(ctx, mc, model.TableBucketCORS, bucket)
	if errors.Is(err, meta.ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var rec corsRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, nil, err
	}
	return &rec, data, nil
}

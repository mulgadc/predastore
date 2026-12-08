package handlers

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

func cacheAt(clock *fakeClock, limit int) *corsCache {
	c := newCORSCache()
	c.now = clock.now
	c.limit = limit
	return c
}

func storeCORSRow(t *testing.T, mc MetaClient, bucket string, rec corsRecord) {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&buf).Encode(&rec))
	require.NoError(t, mc.Put(context.Background(), TableKey(model.TableBucketCORS, bucket), buf.Bytes()))
}

// A change made through another gate is applied here once the cached answer
// expires, and not before.
func TestCORSCacheSeesAnotherGatesChangeAfterTheTTL(t *testing.T) {
	ctx := context.Background()
	mc := newFakeMeta()
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	cache := cacheAt(clock, maxCORSCacheEntries)

	rec, err := cache.lookup(ctx, mc, "b")
	require.NoError(t, err)
	require.Nil(t, rec)

	storeCORSRow(t, mc, "b", corsRecord{Rules: captureRules})

	clock.t = clock.t.Add(corsTTL)
	rec, err = cache.lookup(ctx, mc, "b")
	require.NoError(t, err)
	assert.Nil(t, rec, "the absence read at the start is still within its TTL")

	clock.t = clock.t.Add(time.Nanosecond)
	rec, err = cache.lookup(ctx, mc, "b")
	require.NoError(t, err)
	require.NotNil(t, rec)
	assert.Equal(t, captureRules, rec.Rules)
}

// A bucket with no rules is cached as such, so repeated requests that carry
// Origin cost one state read per TTL, not one each.
func TestCORSCacheCachesAbsence(t *testing.T) {
	ctx := context.Background()
	mc := newFakeMeta()
	cache := cacheAt(&fakeClock{t: time.Unix(1_000_000, 0)}, maxCORSCacheEntries)

	for range 3 {
		_, err := cache.lookup(ctx, mc, "b")
		require.NoError(t, err)
	}
	assert.Equal(t, 1, mc.roundTrips())
}

func TestCORSCacheIsBounded(t *testing.T) {
	cache := cacheAt(&fakeClock{t: time.Unix(1_000_000, 0)}, 3)
	for _, name := range []string{"a", "b", "c", "d"} {
		cache.store(name, nil)
	}
	assert.Len(t, cache.entries, 3)
	assert.Contains(t, cache.entries, "d", "the entry just stored is kept")

	// Replacing an entry already held evicts nothing.
	cache.store("d", &corsRecord{})
	assert.Len(t, cache.entries, 3)
}

type unreachableMeta struct{ *fakeMeta }

func (unreachableMeta) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("replica unreachable")
}

// A failed read is not an answer: caching it as "no rules" would strip the
// headers from every response for a TTL after one bad read.
func TestCORSCacheDoesNotCacheAFailedRead(t *testing.T) {
	cache := cacheAt(&fakeClock{t: time.Unix(1_000_000, 0)}, maxCORSCacheEntries)

	_, err := cache.lookup(context.Background(), unreachableMeta{newFakeMeta()}, "b")

	require.Error(t, err)
	assert.Empty(t, cache.entries)
}

func TestCORSRecordIsBoundToItsBucket(t *testing.T) {
	created := time.Date(2026, 12, 8, 1, 2, 3, 4, time.UTC)
	rec := corsRecord{BucketCreated: created}

	assert.True(t, rec.boundTo(&model.BucketMetadata{CreationDate: created.In(time.FixedZone("x", 3600))}))
	assert.False(t, rec.boundTo(&model.BucketMetadata{CreationDate: created.Add(time.Nanosecond)}))
	assert.False(t, rec.boundTo(nil))
	assert.True(t, (&corsRecord{}).boundTo(&model.BucketMetadata{}), "a declared bucket has no creation time")
}

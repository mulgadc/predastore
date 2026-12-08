package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"unsafe"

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
	row, err := json.Marshal(&rec)
	require.NoError(t, err)
	require.NoError(t, mc.Put(context.Background(), TableKey(model.TableBucketCORS, bucket), row))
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

func (unreachableMeta) LeaderGet(context.Context, string) ([]byte, error) {
	return nil, errors.New("leader unreachable")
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

// staleFollower is a store whose leader has applied a delete that a follower
// has not.
type staleFollower struct {
	*fakeMeta

	stale []byte
}

func (s staleFollower) Get(context.Context, string) ([]byte, error) { return s.stale, nil }

// Rules deleted on the leader are not served again from a follower that is
// behind, by the read that checks them or by the preflights after it.
func TestCORSRulesAreReadFromTheLeader(t *testing.T) {
	stale, err := json.Marshal(&corsRecord{Rules: captureRules})
	require.NoError(t, err)
	cache := cacheAt(&fakeClock{t: time.Unix(1_000_000, 0)}, maxCORSCacheEntries)

	rec, err := cache.load(context.Background(), staleFollower{newFakeMeta(), stale}, "b")

	require.NoError(t, err)
	assert.Nil(t, rec)
}

// A name taken from a request is copied before it is kept, on the first store
// and on a refresh, so the request line it was sliced from is not held.
func TestCORSCacheKeepsItsOwnCopyOfTheName(t *testing.T) {
	sliced := func() string {
		line := "OPTIONS /" + strings.Repeat("b", 64) + "?" + strings.Repeat("q", 1<<16)
		return line[9 : 9+64]
	}
	cache := cacheAt(&fakeClock{t: time.Unix(1_000_000, 0)}, maxCORSCacheEntries)

	for _, step := range []string{"first store", "refresh"} {
		name := sliced()
		cache.store(name, nil)

		require.Len(t, cache.entries, 1, step)
		for key := range cache.entries {
			assert.NotSame(t, unsafe.StringData(name), unsafe.StringData(key), step)
		}
	}
}

// An explicit MaxAgeSeconds of 0 is a rule the client set, and it is still
// set when the rules are read back from state.
func TestCORSRecordKeepsAZeroMaxAge(t *testing.T) {
	mc := newFakeMeta()
	zero := 0
	storeCORSRow(t, mc, "b", corsRecord{Rules: []corsRule{{AllowedOrigins: []string{originA},
		AllowedMethods: []string{"GET"}, MaxAgeSeconds: &zero}}})

	rec, _, err := readCORSRecord(context.Background(), mc, "b")

	require.NoError(t, err)
	require.NotNil(t, rec.Rules[0].MaxAgeSeconds)
	assert.Equal(t, 0, *rec.Rules[0].MaxAgeSeconds)
}

package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// otherGate is a second gate over the harness's store and nodes, with a
// bucket cache of its own.
type otherGate struct {
	h     *condHarness
	cache *BucketCache
}

func newOtherGate(h *condHarness) otherGate {
	return otherGate{h: h, cache: NewBucketCache([]BucketConfig{{Name: "bkt"}})}
}

func (g otherGate) enableVersioning() {
	g.h.t.Helper()
	require.NoError(g.h.t, setBucketVersioning(context.Background(), g.h.mc, g.cache, "bkt", VersioningEnabled))
}

func (g otherGate) put(key string, body []byte) *httptest.ResponseRecorder {
	h := g.h
	return h.serve(PutObject(h.mc, h.bc, h.ring, g.cache, h.cfg), http.MethodPut, "/bkt/"+key, key, body, nil)
}

func (g otherGate) get(key string) *httptest.ResponseRecorder {
	h := g.h
	return h.serve(GetObject(h.mc, h.bc, h.ring, g.cache, h.cfg), http.MethodGet, "/bkt/"+key, key, nil, nil)
}

// primeNeverVersioned makes the harness gate's cache hold "never versioned"
// for an hour, as a gate does that read the status before another changed it.
func (h *condHarness) primeNeverVersioned() {
	h.cache.mu.Lock()
	defer h.cache.mu.Unlock()
	h.cache.versioning["bkt"] = versioningEntry{status: "", expiry: time.Now().Add(time.Hour)}
}

// A gate whose cache still says never versioned, after another gate enabled
// versioning and acknowledged a write of the key, answers 412 to
// If-None-Match: * and the other gate's version stays current.
// Verifies: Q-68.
func TestAStaleVersioningCacheCannotCreateOverAVersionedObject(t *testing.T) {
	h := newCondHarness(t, rsProfiles[0])
	h.primeNeverVersioned()
	b := newOtherGate(h)
	b.enableVersioning()
	written := b.put("lock", body1)
	require.Equal(t, http.StatusOK, written.Code, "body: %s", written.Body.String())
	versionID := written.Header().Get("X-Amz-Version-Id")
	require.NotEmpty(t, versionID)
	status, cached := h.cache.cachedVersioning("bkt")
	require.True(t, cached)
	require.Empty(t, status)

	rr := h.condPut("lock", body2, ifNoneMatchAll)

	requirePreconditionFailedRR(t, rr)
	assert.Zero(t, h.hm.txnCount())
	assert.Empty(t, h.intents())
	got := b.get("lock")
	require.Equal(t, http.StatusOK, got.Code, "body: %s", got.Body.String())
	assert.Equal(t, body1, got.Body.Bytes())
	assert.Equal(t, versionID, got.Header().Get("X-Amz-Version-Id"))
}

// A versioning change between a conditional write's evaluation and its
// transaction is a mismatch. The write evaluates again: 412 when the other
// gate also wrote the key, and 409 when the key is still absent.
// Verifies: Q-68.
func TestAVersioningChangeDuringAConditionalWriteIsAMismatch(t *testing.T) {
	for _, c := range []struct {
		name     string
		alsoPut  bool
		wantCode int
	}{
		{name: "enabled and written", alsoPut: true, wantCode: http.StatusPreconditionFailed},
		{name: "enabled only", wantCode: http.StatusConflict},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newCondHarness(t, rsProfiles[0])
			b := newOtherGate(h)
			var outcome meta.TxnOutcome
			h.hm.setHook(func(n int, next txnFunc) (meta.TxnOutcome, []meta.TxnValue, error) {
				if n == 1 {
					b.enableVersioning()
					if c.alsoPut {
						rr := b.put("lock", body1)
						require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
					}
				}
				o, cur, err := next()
				if n == 1 {
					outcome = o
				}
				return o, cur, err
			})

			rr := h.condPut("lock", body2, ifNoneMatchAll)

			require.Equal(t, c.wantCode, rr.Code, "body: %s", rr.Body.String())
			assert.Equal(t, meta.TxnMismatch, outcome)
			assert.Equal(t, 1, h.hm.txnCount())
			assert.Empty(t, h.intents())
			nullHash := model.ObjectHash("bkt", "lock")
			_, err := h.mc.Get(context.Background(), TableKey(model.TableObjects, string(nullHash[:])))
			require.ErrorIs(t, err, meta.ErrNotFound, "the stale write placed the null version")
			got := b.get("lock")
			if c.alsoPut {
				require.Equal(t, http.StatusOK, got.Code, "body: %s", got.Body.String())
				assert.Equal(t, body1, got.Body.Bytes())
				return
			}
			assert.Equal(t, http.StatusNotFound, got.Code, "body: %s", got.Body.String())
		})
	}
}

// A condition that fails on the first read answers before the write asks
// for an epoch, so a minter that cannot reserve one sees no attempt.
// Verifies: Q-68.
func TestAFailedConditionAnswersBeforeAnyEpochIsReserved(t *testing.T) {
	for _, c := range []struct {
		name     string
		key      string
		header   func(stale string) http.Header
		wantCode int
	}{
		{name: "create over an existing key", key: "lock", wantCode: http.StatusPreconditionFailed,
			header: func(string) http.Header { return ifNoneMatchAll }},
		{name: "stale If-Match", key: "lock", wantCode: http.StatusPreconditionFailed, header: ifMatch},
		{name: "If-Match on an absent key", key: "absent", wantCode: http.StatusNotFound, header: ifMatch},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newCondHarness(t, rsProfiles[0])
			stale := h.mustPut("lock", body1)
			h.mustPut("lock", body2)
			mc := armMinterFailure(h.cfg.Epochs, "refused")
			gets, txns := mc.counts()

			rr := h.condPut(c.key, []byte("new body"), c.header(stale))

			require.Equal(t, c.wantCode, rr.Code, "body: %s", rr.Body.String())
			afterGets, afterTxns := mc.counts()
			assert.Equal(t, gets, afterGets, "the minter read its ceiling")
			assert.Equal(t, txns, afterTxns, "the minter sent a reservation")
			assert.Zero(t, h.hm.txnCount())
			h.requireBody("lock", body2)
		})
	}
}

// A condition that holds still needs an epoch: a failed reservation answers
// 503 SlowDown and nothing is written.
// Verifies: Q-68.
func TestAHeldConditionWithNoEpochIsSlowDown(t *testing.T) {
	h := newCondHarness(t, rsProfiles[0])
	mc := armMinterFailure(h.cfg.Epochs, "refused")
	_, txns := mc.counts()

	rr := h.condPut("lock", body1, ifNoneMatchAll)

	require.Equal(t, http.StatusServiceUnavailable, rr.Code, "body: %s", rr.Body.String())
	assert.Contains(t, rr.Body.String(), "<Code>SlowDown</Code>")
	_, afterTxns := mc.counts()
	assert.Greater(t, afterTxns, txns, "no reservation was sent")
	assert.Zero(t, h.hm.txnCount())
	assert.Empty(t, h.intents())
	assert.Equal(t, http.StatusNotFound, h.get("lock").Code)
}

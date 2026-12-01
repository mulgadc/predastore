package gate

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/handlers"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errWriterCrashed = errors.New("the writer crashed before its transaction")

// crashMeta is the store as a writer that crashes before its transaction
// sees it: while crashed is set, every transaction has an unknown outcome.
// It serialises calls, as the replica does, so a pass's workers can share it.
type crashMeta struct {
	*fakeMeta

	mu      sync.Mutex
	crashed atomic.Bool
}

func (m *crashMeta) Txn(ctx context.Context, checks []meta.TxnCheck, writes []meta.TxnWrite) (meta.TxnOutcome, []meta.TxnValue, error) {
	if m.crashed.Load() {
		return meta.TxnUnknown, nil, errWriterCrashed
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.Txn(ctx, checks, writes)
}

func (m *crashMeta) Get(ctx context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.Get(ctx, key)
}

func (m *crashMeta) LeaderGet(ctx context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.LeaderGet(ctx, key)
}

func (m *crashMeta) Put(ctx context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.Put(ctx, key, value)
}

func (m *crashMeta) Swap(ctx context.Context, key string, value []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.Swap(ctx, key, value)
}

func (m *crashMeta) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.Delete(ctx, key)
}

func (m *crashMeta) Scan(ctx context.Context, prefix string, limit int) ([]meta.Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.Scan(ctx, prefix, limit)
}

func (m *crashMeta) ScanFrom(ctx context.Context, prefix, after string, limit int) ([]meta.Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.ScanFrom(ctx, prefix, after, limit)
}

func (m *crashMeta) LeaderScanFrom(ctx context.Context, prefix, after string, limit int) ([]meta.Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fakeMeta.LeaderScanFrom(ctx, prefix, after, limit)
}

// splitRoleGate is a gate on a host with no blob node: every blob node it
// writes to is remote.
func splitRoleGate(t *testing.T, reaperOn bool) (keyGate, *crashMeta) {
	t.Helper()
	return reaperGate(t, reaperOn, nil)
}

func reaperGate(t *testing.T, reaperOn bool, local []config.NodeID) (keyGate, *crashMeta) {
	t.Helper()
	cfg := newAuthTestConfig()
	blob := newMemBlob()
	mc := &crashMeta{fakeMeta: newFakeMeta(t)}
	cfg.Blob, cfg.Meta = blob, mc
	cfg.RS = RS{Data: 2, Parity: 1}
	cfg.BlobNodeIDs = []config.NodeID{1, 2, 3}
	cfg.LocalBlobNodeIDs = local
	cfg.Reaper = ReaperConfig{Enabled: reaperOn, IntentMaxAge: time.Nanosecond}
	g := keyGate{t: t, server: newTestGateAsSet(t, cfg), region: cfg.Region, blob: blob}
	return g, mc
}

func intentRows(mc *crashMeta) map[string][]byte {
	rows := map[string][]byte{}
	for k, v := range mc.rows {
		if strings.HasPrefix(k, handlers.IntentPrefix) {
			rows[k] = v
		}
	}
	return rows
}

// A gate with no local blob node runs the reaper, and its pass settles an
// interrupted conditional write: the held shards are aborted and the previous
// object stays current. The intent age is shortened, not waited for.
// Verifies: ADR-0003:S7, ADR-0003:S8, ADR-0003:S11.
func TestS7_AGateWithNoLocalBlobNodeSettlesAnInterruptedConditionalWrite(t *testing.T) {
	g, mc := splitRoleGate(t, true)
	require.NotNil(t, g.server.reaper, "a gate with no local blob node must run the reaper")
	etag := g.putETag("lock", []byte("old"))

	mc.crashed.Store(true)
	rr := g.do(http.MethodPut, sdkPath("lock"), []byte("new"), http.Header{"If-Match": {etag}})
	require.NotEqual(t, http.StatusOK, rr.Code, "setup: the write must not complete: %s", rr.Body.String())
	mc.crashed.Store(false)

	rows := intentRows(mc)
	require.Len(t, rows, 1, "setup: the interrupted write must leave its intent")
	var id handlers.IntentID
	for k, v := range rows {
		var ok bool
		id, ok = handlers.ParseIntentKey(k)
		require.True(t, ok)
		in, err := handlers.DecodeIntent(v)
		require.NoError(t, err)
		require.Equal(t, handlers.IntentPending, in.State)
	}
	require.NotZero(t, g.blob.preparedAt(id.Epoch), "setup: the write must leave held shards")

	require.NoError(t, g.server.reaper.Pass(t.Context()))

	assert.Empty(t, intentRows(mc), "the pass did not settle the intent")
	assert.Zero(t, g.blob.preparedAt(id.Epoch), "the pass left held shards of the aborted write")
	g.requireBody("lock", "old")
}

// A gate with the reaper disabled refuses a conditional write before it
// writes an intent or a shard, and still serves an unconditional one.
func TestAGateWithTheReaperDisabledRefusesAConditionalWrite(t *testing.T) {
	g, mc := splitRoleGate(t, false)
	require.Nil(t, g.server.reaper)
	g.putETag("lock", []byte("old"))
	before := g.blob.mutationCount()

	for _, header := range []http.Header{{"If-None-Match": {"*"}}, {"If-Match": {"*"}}} {
		rr := g.do(http.MethodPut, sdkPath("lock"), []byte("new"), header)
		require.Equal(t, http.StatusNotImplemented, rr.Code, "body: %s", rr.Body.String())
		assert.Contains(t, rr.Body.String(), "<Code>NotImplemented</Code>")
	}

	assert.Empty(t, intentRows(mc), "a refused write left an intent")
	assert.Equal(t, before, g.blob.mutationCount(), "a refused write changed a shard")
	g.requireBody("lock", "old")
}

// A gate with no local blob node leaves a tombstone and its shards alone,
// while a gate with one reclaims them in the same pass. Only a gate on a blob
// host deletes shards for a tombstone.
func TestOnlyAGateWithALocalBlobNodeReclaimsATombstone(t *testing.T) {
	for _, c := range []struct {
		name    string
		local   []config.NodeID
		reclaim bool
	}{
		{name: "gate only", local: nil, reclaim: false},
		{name: "gate with a blob node", local: []config.NodeID{1}, reclaim: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			g, mc := reaperGate(t, true, c.local)
			const epoch = 7
			hash := model.ObjectHash("local", "gone")
			info := handlers.DeletedObjectInfo{
				Bucket: "local", Key: "gone", ObjectHash: hash, WriteEpoch: epoch,
				DataShardNodes: []config.NodeID{1, 2}, ParityNodes: []config.NodeID{3},
			}
			var buf bytes.Buffer
			require.NoError(t, gob.NewEncoder(&buf).Encode(info))
			row := handlers.TableKey(model.TableObjects, handlers.DeletedObjectKey("local", "gone", hash, epoch))
			mc.rows[row] = buf.Bytes()
			g.blob.mu.Lock()
			for i, n := range []config.NodeID{1, 2, 3} {
				g.blob.live[memShardID{n, hash, uint32(i)}] = memShard{data: []byte("x"), epoch: epoch}
			}
			g.blob.mu.Unlock()

			require.NoError(t, g.server.reaper.Pass(t.Context()))

			_, kept := mc.rows[row]
			g.blob.mu.Lock()
			shards := len(g.blob.live)
			g.blob.mu.Unlock()
			if c.reclaim {
				assert.False(t, kept, "the tombstone was not reclaimed")
				assert.Zero(t, shards, "the tombstoned shards were not deleted")
				return
			}
			assert.True(t, kept, "a gate-only pass removed a tombstone")
			assert.Equal(t, 3, shards, "a gate-only pass deleted a tombstoned shard")
		})
	}
}

// preparedAt counts the shards held, not yet committed, at one epoch.
func (b *memBlob) preparedAt(epoch uint64) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, s := range b.prepared {
		if s.epoch == epoch {
			n++
		}
	}
	return n
}

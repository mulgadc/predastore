package reaper

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/blob/engine"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/handlers"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/mulgadc/predastore/internal/rpc"
	"github.com/mulgadc/predastore/internal/storetest"
	"github.com/mulgadc/predastore/internal/transport"
	"github.com/stretchr/testify/require"
)

// restartableNodes are real blob nodes that stop and start again on their
// own stores. Each checks recovered shards against placement in one meta
// store, as a blob node checks them against the meta replicas.
type restartableNodes struct {
	t      *testing.T
	host   string
	store  *gateMeta
	client *blob.Client
	ids    []config.NodeID
	dirs   map[config.NodeID]string
	stops  map[config.NodeID]func()
}

const restartBasePort = 7600

func startRestartableNodes(t *testing.T, store *gateMeta, n int) (*restartableNodes, *blob.Client) {
	t.Helper()
	host := fmt.Sprintf("held-restart-%d-%s", pipeHostSeq.Add(1), strings.NewReplacer("/", "-", " ", "-").Replace(t.Name()))
	const clientNode = config.NodeID(99)
	r := &restartableNodes{t: t, host: host, store: store, dirs: map[config.NodeID]string{}, stops: map[config.NodeID]func(){}}
	nodes := make([]config.Node, 0, n+1)
	for i := range n {
		id := config.NodeID(i + 1)
		r.ids = append(r.ids, id)
		r.dirs[id] = t.TempDir()
		nodes = append(nodes, config.Node{ID: id, Role: config.RoleBlob, Port: restartBasePort + int(id)})
		r.start(id)
	}
	nodes = append(nodes, config.Node{ID: clientNode, Role: config.RoleBlob, Port: restartBasePort + int(clientNode)})

	clientTr := transport.NewPipeTransport(host, restartBasePort+int(clientNode))
	t.Cleanup(func() { clientTr.Close() })
	res, err := rpc.NewResolver(&config.Config{Hosts: []config.Host{{ID: 1, Addr: host, Nodes: nodes}}}, clientNode, clientTr)
	require.NoError(t, err)
	pool := rpc.NewConnPool(clientNode, res)
	t.Cleanup(func() { _ = pool.Close() })
	client, err := blob.NewClient(blob.ClientConfig{
		Client: rpc.NewClient(pool), EnvelopeTimeout: 5 * time.Second, IdleTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	r.client = client
	return r, client
}

// authority answers whether the object placement names this holder at epoch.
func (r *restartableNodes) authority(holder config.NodeID) func(context.Context, [32]byte, uint32, uint64) (bool, error) {
	return func(ctx context.Context, key [32]byte, index uint32, epoch uint64) (bool, error) {
		raw, err := r.store.Get(ctx, handlers.TableKey(model.TableObjects, string(key[:])))
		if errors.Is(err, meta.ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		place, err := handlers.DecodePlacement(raw)
		if err != nil {
			return false, err
		}
		nodes := place.AllNodes()
		return place.WriteEpoch == epoch && int(index) < len(nodes) && nodes[index] == holder, nil
	}
}

func (r *restartableNodes) start(id config.NodeID) {
	t := r.t
	t.Helper()
	tr := transport.NewPipeTransport(r.host, restartBasePort+int(id))
	ln, err := tr.Listen()
	require.NoError(t, err)
	// No compaction pass runs in a test, so only a request settles a shard.
	srv, err := blob.New(blob.Config{
		NodeID: id, DataDir: r.dirs[id], AEAD: storetest.TestAEAD(), Listeners: []transport.Listener{ln},
		Compaction: time.Hour, AuthorizeRecoveredPrepare: r.authority(id),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			<-done
			tr.Close()
		})
	}
	r.stops[id] = stop
	t.Cleanup(stop)
}

// restartAll stops every node and starts it again, so each runs its startup
// recovery over what it held. A node answers only after its recovery is
// done, so the first answer is where the restart ends.
func (r *restartableNodes) restartAll() {
	for _, id := range r.ids {
		r.stops[id]()
		r.start(id)
	}
	for _, id := range r.ids {
		_, err := r.client.Stat(context.Background(), id, blob.StatRequest{Key: [32]byte{0xff}})
		require.ErrorIs(r.t, err, blob.ErrNotFound, "node %d did not answer after its restart", id)
	}
}

// servesRecovered stops a node, opens its store directly, and reports whether
// it still holds a shard of epoch outside the live and retained rows.
func (r *restartableNodes) servesRecovered(id config.NodeID, key [32]byte, index int, epoch uint64) bool {
	t := r.t
	t.Helper()
	r.stops[id]()
	defer r.start(id)
	st, err := engine.Open(r.dirs[id], engine.WithAEAD(storetest.TestAEAD()))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	always := func(context.Context, [32]byte, uint32, uint64) (bool, error) { return true, nil }
	reader, err := st.LookupRecoveredAt(context.Background(), key, uint32(index), epoch, always)
	if errors.Is(err, engine.ErrKeyNotFound) || errors.Is(err, engine.ErrNotPrepared) {
		return false
	}
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	return true
}

func newRestartGate(t *testing.T) (*intentGate, *restartableNodes) {
	t.Helper()
	store := newGateMeta()
	nodes, bc := startRestartableNodes(t, store, 4)
	return newIntentGateOn(t, store, bc, nodes.ids), nodes
}

// The reaper's abort of a fenced write reclaims the held shards that a blob
// restart moved aside, and the previous object stays current.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_AnAbortAfterABlobRestartReclaimsTheHeldShards(t *testing.T) {
	g, nodes := newRestartGate(t)
	etag := g.mustPut("lock", body1)
	g.wm.setHook(func(int, txnFunc) (meta.TxnOutcome, []meta.TxnValue, error) {
		g.wm.dead.Store(true)
		return meta.TxnUnknown, nil, errCrashed
	})
	rr := g.condPut("lock", body2, ifMatch(etag))
	require.NotEqual(t, http.StatusOK, rr.Code)
	id, in, _ := g.onlyIntent()
	require.Equal(t, handlers.IntentPending, in.State)

	nodes.restartAll()
	for i, node := range in.Nodes {
		require.True(t, nodes.servesRecovered(node, id.Hash, i, id.Epoch),
			"setup: node %d must hold index %d aside after the restart", node, i)
	}

	g.age()
	g.pass()

	g.requireConverged(id, in, false)
	for i, node := range in.Nodes {
		require.False(t, nodes.servesRecovered(node, id.Hash, i, id.Epoch),
			"node %d still holds index %d of the aborted write", node, i)
	}
	g.requireBody("lock", body1)
}

// A blob restart between the prepare and the write's transaction does not
// fail a writer that outlives it: its commit publishes the held shards, and
// the new object is live before any read.
func TestACommitAfterABlobRestartPublishesTheHeldShards(t *testing.T) {
	g, nodes := newRestartGate(t)
	etag := g.mustPut("lock", body1)
	var id handlers.IntentID
	var in handlers.Intent
	g.wm.setHook(func(n int, next txnFunc) (meta.TxnOutcome, []meta.TxnValue, error) {
		if n == 1 {
			id, in, _ = g.onlyIntent()
			nodes.restartAll()
		}
		return next()
	})

	rr := g.condPut("lock", body2, ifMatch(etag))

	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	require.Empty(t, g.intents(), "the committed write left its intent")
	g.requireLiveAt(id, in)
	g.requireBody("lock", body2)
}

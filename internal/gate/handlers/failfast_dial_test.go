package handlers

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/placement"
	"github.com/mulgadc/predastore/internal/rpc"
	"github.com/mulgadc/predastore/internal/storetest"
	"github.com/mulgadc/predastore/internal/transport"
	"github.com/stretchr/testify/require"
)

// failFastGate is an RS(2,1) gate over three pipe blob nodes whose servers the
// test starts. A node with a listener and no server takes each dial
// and never answers it, as a frozen node does.
type failFastGate struct {
	*realStoreGate

	pool      *rpc.ConnPool
	listeners map[config.NodeID]transport.Listener
}

func newFailFastGate(t testing.TB, dialTimeout time.Duration) *failFastGate {
	t.Helper()
	host := fmt.Sprintf("failfast-%d", pipeHostSeq.Add(1))
	const clientNode, basePort = config.NodeID(99), 7500
	ids := []config.NodeID{1, 2, 3}

	nodes := []config.Node{{ID: clientNode, Role: config.RoleBlob, Port: basePort + int(clientNode)}}
	g := &failFastGate{listeners: map[config.NodeID]transport.Listener{}}
	for _, id := range ids {
		nodes = append(nodes, config.Node{ID: id, Role: config.RoleBlob, Port: basePort + int(id)})
		tr := transport.NewPipeTransport(host, basePort+int(id))
		t.Cleanup(func() { tr.Close() })
		ln, err := tr.Listen()
		require.NoError(t, err)
		g.listeners[id] = ln
	}
	clusterCfg := &config.Config{Hosts: []config.Host{{ID: 1, Addr: host, Nodes: nodes}}}

	clientTr := transport.NewPipeTransport(host, basePort+int(clientNode))
	t.Cleanup(func() { clientTr.Close() })
	res, err := rpc.NewResolver(clusterCfg, clientNode, clientTr)
	require.NoError(t, err)
	g.pool = rpc.NewConnPool(clientNode, res, rpc.WithFailFastDial(ids), rpc.WithDialTimeout(dialTimeout))
	t.Cleanup(func() { _ = g.pool.Close() })
	client, err := blob.NewClient(blob.ClientConfig{
		Client:          rpc.NewClient(g.pool),
		EnvelopeTimeout: 5 * time.Second,
		IdleTimeout:     5 * time.Second,
	})
	require.NoError(t, err)

	epochs := mustEpochs(clientNode)
	g.realStoreGate = &realStoreGate{
		mc:   newFakeMeta(),
		bc:   &faultyBlob{BlobClient: client, epochs: epochs},
		ring: placement.NewRing(ids),
		cfg: Config{
			Region: "ap-southeast-2", DataShards: 2, ParityShards: 1,
			DegradedWrites: true, HintedHandoff: true,
			Epochs: epochs,
		},
		cache: NewBucketCache([]BucketConfig{{Name: "bkt"}}),
	}
	return g
}

// start runs a blob server on a node's listener until the test ends.
func (g *failFastGate) start(t testing.TB, id config.NodeID) {
	t.Helper()
	srv, err := blob.New(blob.Config{
		NodeID:    id,
		DataDir:   t.TempDir(),
		AEAD:      storetest.TestAEAD(),
		Listeners: []transport.Listener{g.listeners[id]},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// After a silent holder answers again, PUTs that keep arriving write full
// stripes to it within 10 s. A key is on node 3 if it reads with node 1 shut
// out of reads, which an object written while node 3 was silent cannot.
func TestWritesReturnToFullWidthWhenASilentHolderAnswers(t *testing.T) {
	const dialTimeout = 2 * time.Second
	g := newFailFastGate(t, dialTimeout)
	g.start(t, 1)
	g.start(t, 2)

	first := g.put("first", []byte("written while node 3 is silent"))
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())

	start := time.Now()
	rr := g.put("degraded", []byte("written after node 3 failed fast"))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Less(t, time.Since(start), dialTimeout/2,
		"a PUT after the first waited for a dial to the silent node")

	onNode3 := func(key string) bool {
		g.bc.downForReads(1)
		defer g.bc.downForReads()
		return g.get(key).Code == http.StatusOK
	}
	require.False(t, onNode3("degraded"), "a key written while node 3 was silent reads without node 1, so the check proves nothing")

	g.start(t, 3)
	thaw := time.Now()
	for i := 0; ; i++ {
		key := fmt.Sprintf("after-thaw-%d", i)
		rr := g.put(key, []byte("body of "+key))
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		reached := onNode3(key)
		elapsed := time.Since(thaw)
		require.Less(t, elapsed, 10*time.Second, "no PUT reached node 3 within 10 s of it answering")
		if reached {
			t.Logf("first shard on node 3 after %s and %d PUTs", elapsed, i+1)
			break
		}
	}
}

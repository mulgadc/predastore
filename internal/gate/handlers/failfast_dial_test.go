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
// test starts and stops. A node with a listener and no server takes each dial
// and never answers it, as a frozen node does.
type failFastGate struct {
	*realStoreGate

	pool      *rpc.ConnPool
	listeners map[config.NodeID]transport.Listener
	stops     map[config.NodeID]func()
}

func newFailFastGate(t testing.TB, dialTimeout time.Duration) *failFastGate {
	t.Helper()
	host := fmt.Sprintf("failfast-%d", pipeHostSeq.Add(1))
	const clientNode, basePort = config.NodeID(99), 7500
	ids := []config.NodeID{1, 2, 3}

	nodes := []config.Node{{ID: clientNode, Role: config.RoleBlob, Port: basePort + int(clientNode)}}
	g := &failFastGate{listeners: map[config.NodeID]transport.Listener{}, stops: map[config.NodeID]func(){}}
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

// start runs a blob server on a node's listener. stop ends it.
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
	stopped := false
	g.stops[id] = func() {
		if !stopped {
			stopped = true
			cancel()
			<-done
		}
	}
	t.Cleanup(g.stops[id])
}

// After a silent holder answers again, the gate writes full stripes to it: a
// later object survives the loss of another holder, which an object written
// while the holder was down does not.
func TestWritesReturnToFullWidthWhenASilentHolderAnswers(t *testing.T) {
	const dialTimeout = 2 * time.Second
	g := newFailFastGate(t, dialTimeout)
	g.start(t, 1)
	g.start(t, 2)

	first := g.put("first", []byte("written while node 3 is silent"))
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())

	start := time.Now()
	degraded := []byte("written after node 3 failed fast")
	rr := g.put("degraded", degraded)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Less(t, time.Since(start), dialTimeout/2,
		"a PUT after the first waited for a dial to the silent node")

	g.start(t, 3)
	require.Eventually(t, func() bool {
		_, err := g.pool.Dial(context.Background(), 3)
		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "the pool never reconnected to node 3")

	full := []byte("written after node 3 answered")
	rr = g.put("full", full)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	g.stops[1]()
	rr = g.get("full")
	require.Equal(t, http.StatusOK, rr.Code, "an object written after node 3 answered is not on node 3: %s", rr.Body.String())
	require.Equal(t, full, rr.Body.Bytes())

	// The control: with one holder left, the degraded object cannot be read.
	rr = g.get("degraded")
	require.NotEqual(t, http.StatusOK, rr.Code, "the degraded object was readable from one node, so the check above proves nothing")
}

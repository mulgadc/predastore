package hostfault_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/transport"
	"github.com/stretchr/testify/require"
)

// startHostWithSilentMetaReplica runs host 1 (a gate, meta replicas 2 and 6 and
// blob nodes 3, 4 and 7) of a cluster whose meta replica 5 is on host 2, which
// is only the silent peer. Replicas 2 and 6 hold a quorum without it.
func startHostWithSilentMetaReplica(t *testing.T, peer *silentPeer) gate {
	t.Helper()
	return startHost(t, []config.Node{
		{ID: 2, Role: config.RoleMeta, Port: freeUDPPort(t)},
		{ID: 3, Role: config.RoleBlob, Port: freeUDPPort(t)},
		{ID: 4, Role: config.RoleBlob, Port: freeUDPPort(t)},
		{ID: 6, Role: config.RoleMeta, Port: freeUDPPort(t)},
		{ID: 7, Role: config.RoleBlob, Port: freeUDPPort(t)},
	}, config.Node{ID: 5, Role: config.RoleMeta, Port: peer.port()})
}

// A PUT reads its bucket's versioning status, which a bucket that was never
// versioned does not have. With one meta replica silent, a live leader can
// answer that, so the PUT must not wait for a dial to the silent replica.
// Seen in the E2E nightly gate failover test: every PUT on the gate that took
// over waited 5 s each time the gate's cached status expired.
func TestPutDoesNotWaitOnASilentMetaReplicaForTheVersioningStatus(t *testing.T) {
	peer := newSilentPeer(t, "127.0.0.2")
	g := startHostWithSilentMetaReplica(t, peer)

	g.firstPut(t, "first", []byte("first object"))
	require.Positive(t, peer.attempts(), "the host never dialled the silent replica")

	// A new bucket has no cached versioning status, so its first PUT reads it.
	const fresh = "hostfault-fresh"
	created := time.Now()
	status, out := g.doAt(t, http.MethodPut, "/"+fresh, nil)
	t.Logf("CreateBucket took %s", time.Since(created))
	require.Equal(t, http.StatusOK, status, "CreateBucket: %s", out)

	body := []byte("object in a bucket with no cached versioning status")
	start := time.Now()
	status, out = g.doAt(t, http.MethodPut, "/"+fresh+"/object", body)
	elapsed := time.Since(start)
	t.Logf("PUT to a fresh bucket took %s", elapsed)
	require.Equal(t, http.StatusOK, status, "PUT: %s", out)
	require.Less(t, elapsed, transport.DialHandshakeIdleTimeout()/2,
		"the PUT took %s: it waited for a dial to the silent meta replica", elapsed)

	status, got := g.doAt(t, http.MethodGet, "/"+fresh+"/object", nil)
	require.Equal(t, http.StatusOK, status, "GET: %s", got)
	require.Equal(t, body, got)
}

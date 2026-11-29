package meta

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/rpc"
	"github.com/mulgadc/predastore/internal/transport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// refusingReplica answers every put as not the leader, naming none: an
// election that never settles.
type refusingReplica struct {
	mu   sync.Mutex
	seen int
}

func (r *refusingReplica) handlePut(_ context.Context, _ MetaRequest, stream transport.Stream) error {
	if _, err := io.ReadAll(stream); err != nil {
		return err
	}
	r.mu.Lock()
	r.seen++
	r.mu.Unlock()
	return respond(stream, &MetaResponse{Err: ErrCodeNotLeader})
}

func (r *refusingReplica) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seen
}

// Refusals are waited out for refusalWait and then count against the attempts,
// so a write during an election outlasts the election and still ends.
func TestAWriteWaitsOutRefusalsThenGivesUp(t *testing.T) {
	replica := &refusingReplica{}
	tr := transport.NewPipeTransport("swap-retry-host", 6301)
	t.Cleanup(func() { tr.Close() })
	ln, err := tr.Listen()
	require.NoError(t, err)
	mux := rpc.NewMux()
	rpc.RegisterHandler(mux, OpMetaPut, replica.handlePut)
	srv, err := rpc.NewServer(mux, []transport.Listener{ln}, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	client := newSwapRetryClient(t, swapRetryCfg())
	// Each reading of the clock moves it 500 ms, so the wait ends after ten
	// refusals without the test waiting five seconds.
	var ticks atomic.Int64
	start := time.Now()
	client.now = func() time.Time { return start.Add(time.Duration(ticks.Add(1)) * 500 * time.Millisecond) }

	err = client.Put(context.Background(), "key", []byte("v"))
	require.ErrorIs(t, err, ErrNotLeader)
	attempts := client.maxRetries * len(client.replicas)
	assert.Greater(t, replica.calls(), attempts, "refusals inside the wait do not use up the attempts")
	assert.Less(t, replica.calls(), attempts+20, "refusals after the wait count against the attempts")
}

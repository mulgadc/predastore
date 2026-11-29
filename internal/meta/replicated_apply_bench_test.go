package meta

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkMetaApplyReplicated is BenchmarkMetaApply on three voters, so every
// apply also crosses the raft stream layer to the followers, as on a cluster.
func BenchmarkMetaApplyReplicated(b *testing.B) {
	value := bytes.Repeat([]byte{0x70}, 48)
	for _, callers := range []int{1, 16} {
		b.Run(fmt.Sprintf("value=48B/callers=%d", callers), func(b *testing.B) {
			cluster := startMapHeadTestCluster(b)
			leader := cluster.replicas[cluster.leader(b, cluster.client(cluster.voters...))]
			var n atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			var wg sync.WaitGroup
			for range callers {
				wg.Go(func() {
					for {
						i := n.Add(1)
						if i > uint64(b.N) {
							return
						}
						key := fmt.Sprintf("objects/%d", i)
						if err := leader.apply(Command{Type: CommandPut, Key: []byte(key), Value: value}); err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
		})
	}
}

// BenchmarkMetaClientPut is a metadata write as the gate makes it: through the
// client, with the leader cached, on three voters.
func BenchmarkMetaClientPut(b *testing.B) {
	value := bytes.Repeat([]byte{0x70}, 48)
	for _, callers := range []int{1, 16} {
		b.Run(fmt.Sprintf("value=48B/callers=%d", callers), func(b *testing.B) {
			cluster := startMapHeadTestCluster(b)
			client := cluster.client(cluster.voters...)
			client.cacheLeader(cluster.leader(b, client))
			var n atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			var wg sync.WaitGroup
			for range callers {
				wg.Go(func() {
					for {
						i := n.Add(1)
						if i > uint64(b.N) {
							return
						}
						if err := client.Put(b.Context(), fmt.Sprintf("objects/%d", i), value); err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
		})
	}
}

package hostfault_test

import (
	"time"

	"github.com/mulgadc/predastore/internal/transport"
)

// The healthy PUTs these tests compare with the handshake timeout took at most
// 19 ms (one PUT, bound 500 ms) and 57 ms (five PUTs, bound 1 s) under -cover
// and -race on an 8 vCPU Xeon Gold 6148: a margin of more than 15 times.
func init() {
	transport.SetDialHandshakeIdleTimeout(time.Second)
}

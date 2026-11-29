package gate

//test:in-package — handlerConfig is unexported, and this pins that the
// stream_range_reads setting reaches the handlers rather than stopping here.

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStreamRangeReadsReachTheHandlers(t *testing.T) {
	t.Parallel()
	off := &Config{RS: RS{Data: 2, Parity: 1}}
	assert.False(t, off.handlerConfig().StreamRangeReads)

	on := &Config{RS: RS{Data: 2, Parity: 1, StreamRangeReads: true}}
	assert.True(t, on.handlerConfig().StreamRangeReads)
}

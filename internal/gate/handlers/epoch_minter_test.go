package handlers

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"path"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mustEpochs is the minter every write-path fixture needs. Node 1 unless the
// test is about two gates, in which case it wants two of these. It takes no
// testing.T because the write benchmarks build a fixture too.
func mustEpochs(node config.NodeID) *EpochMinter {
	m, err := NewEpochMinterWith(node, newCeilingMeta(), memOptions(newMemFS()))
	if err != nil {
		panic(err)
	}
	return m
}

// ceilingMeta is a leader-read store for the minter that counts its calls.
// A fault, when set, answers each transaction in place of the store; one
// that answers apply applies the transaction first, as a lost reply does.
type ceilingMeta struct {
	mu       sync.Mutex
	rows     map[string][]byte
	gets     int
	txns     int
	getErr   error
	txnFault func() (outcome meta.TxnOutcome, apply bool)
	// order, when set, records each transaction beside the file operations.
	order *opLog
}

func newCeilingMeta() *ceilingMeta { return &ceilingMeta{rows: map[string][]byte{}} }

func (c *ceilingMeta) LeaderGet(_ context.Context, key string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gets++
	if c.getErr != nil {
		return nil, c.getErr
	}
	v, ok := c.rows[key]
	if !ok {
		return nil, meta.ErrNotFound
	}
	return slices.Clone(v), nil
}

func (c *ceilingMeta) Txn(_ context.Context, checks []meta.TxnCheck, writes []meta.TxnWrite) (meta.TxnOutcome, []meta.TxnValue, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.txns++
	c.order.add("txn")
	if c.txnFault != nil {
		outcome, apply := c.txnFault()
		if apply {
			applyTxnWrites(c.rows, writes)
		}
		return outcome, nil, errors.New("injected transaction fault")
	}
	if ok, current := evalTxnChecks(c.rows, checks); !ok {
		return meta.TxnMismatch, current, nil
	}
	applyTxnWrites(c.rows, writes)
	return meta.TxnApplied, nil, nil
}

var _ EpochMeta = (*ceilingMeta)(nil)

// opLog is the order in which file operations and transactions happened.
type opLog struct {
	mu  sync.Mutex
	ops []string
}

func (l *opLog) add(op string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ops = append(l.ops, op)
}

func (l *opLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.ops)
}

// memFS is an in-memory ceiling filesystem. A file is durable once its
// directory is synced after the rename that placed it; crash drops the rest.
type memFS struct {
	mu       sync.Mutex
	files    map[string][]byte
	durable  map[string][]byte
	readErr  error
	writeErr error
	order    *opLog
}

func newMemFS() *memFS {
	return &memFS{files: map[string][]byte{}, durable: map[string][]byte{}}
}

var _ ceilingFS = (*memFS)(nil)

func memOptions(m *memFS) EpochMinterOptions { return EpochMinterOptions{Dir: "/gate", fs: m} }

func (m *memFS) MkdirAll(string) error { return nil }

func (m *memFS) ReadFile(name string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.readErr != nil {
		return nil, m.readErr
	}
	v, ok := m.files[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return slices.Clone(v), nil
}

func (m *memFS) WriteFileSync(name string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.order.add("write+sync " + path.Base(name))
	if m.writeErr != nil {
		return m.writeErr
	}
	m.files[name] = slices.Clone(data)
	return nil
}

func (m *memFS) Rename(oldpath, newpath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.order.add("rename " + path.Base(oldpath) + " " + path.Base(newpath))
	v, ok := m.files[oldpath]
	if !ok {
		return fs.ErrNotExist
	}
	delete(m.files, oldpath)
	m.files[newpath] = v
	return nil
}

func (m *memFS) SyncDir(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.order.add("syncdir " + dir)
	for name, v := range m.files {
		if path.Dir(name) == dir {
			m.durable[name] = slices.Clone(v)
		}
	}
	return nil
}

// crash keeps only what a synced directory made durable.
func (m *memFS) crash() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files = maps.Clone(m.durable)
}

// frozen pins the minter's clock so a test can hold a millisecond open for as
// long as it likes, which is the only way to reach the sequence field.
func frozen(m *EpochMinter, at time.Time) *time.Time {
	now := at
	m.now = func() time.Time { return now }
	return &now
}

func epochParts(e uint64) (ms int64, node, seq uint64) {
	return int64((e &^ epochMark) >> epochMsShift),
		e >> epochSeqBits & epochNodeMax,
		e & epochSeqMax
}

func TestAMintedEpochUnpacksToWhatWentIntoIt(t *testing.T) {
	m := mustEpochs(7)
	at := time.UnixMilli(1_800_000_000_123)
	frozen(m, at)

	e, err := m.Next(t.Context())
	require.NoError(t, err)

	ms, node, seq := epochParts(e)
	assert.Equal(t, epochMark, e&epochMark, "bit 63 is not set")
	assert.Equal(t, at.UnixMilli(), ms)
	assert.Equal(t, uint64(7), node)
	assert.Equal(t, uint64(0), seq)
	assert.Equal(t, at.UTC(), EpochTime(e))
}

func TestNoMintIsEverZero(t *testing.T) {
	m := mustEpochs(1)
	for range 1000 {
		e, err := m.Next(t.Context())
		require.NoError(t, err)
		require.NotZero(t, e, "epoch zero is reserved for an unset record")
	}
}

func TestAFrozenClockStillIssuesRisingEpochs(t *testing.T) {
	m := mustEpochs(1)
	frozen(m, time.UnixMilli(1_800_000_000_000))

	seen := make(map[uint64]bool, 4096)
	prev := uint64(0)
	for i := range 4096 {
		e, err := m.Next(t.Context())
		require.NoError(t, err)
		require.Greater(t, e, prev, "the minter repeated or went backwards at mint %d", i)
		require.False(t, seen[e], "duplicate epoch at mint %d", i)
		seen[e], prev = true, e
	}
}

func TestASpentSequenceBorrowsTheNextMillisecond(t *testing.T) {
	m := mustEpochs(1)
	at := time.UnixMilli(1_800_000_000_000)
	frozen(m, at)

	// One mint per sequence value, so the next one has nowhere left to go.
	for i := 0; i <= epochSeqMax; i++ {
		_, err := m.Next(t.Context())
		require.NoError(t, err)
	}

	e, err := m.Next(t.Context())
	require.NoError(t, err)
	ms, _, seq := epochParts(e)
	assert.Equal(t, at.UnixMilli()+1, ms, "the minter should take the next millisecond")
	assert.Equal(t, uint64(0), seq)
}

func TestAClockThatStepsBackwardsCannotReissueAnEpoch(t *testing.T) {
	m := mustEpochs(1)
	at := time.UnixMilli(1_800_000_000_000)
	now := frozen(m, at)

	seen := make(map[uint64]bool)
	var prev uint64
	for i := range 200 {
		// A step back an hour, then a minute, then forward again: NTP is
		// trusted for the reported time, never for the safety property.
		switch i {
		case 50:
			*now = at.Add(-time.Hour)
		case 100:
			*now = at.Add(-time.Minute)
		case 150:
			*now = at.Add(time.Second)
		}

		e, err := m.Next(t.Context())
		require.NoError(t, err)
		require.Greater(t, e, prev, "the minter went backwards with the clock at step %d", i)
		require.False(t, seen[e], "the minter reissued an epoch at step %d", i)
		seen[e], prev = true, e
	}
}

func TestTwoGatesOnOneClockNeverCollide(t *testing.T) {
	a, b := mustEpochs(1), mustEpochs(2)
	at := time.UnixMilli(1_800_000_000_000)
	frozen(a, at)
	frozen(b, at)

	// Identical clock, identical mint count: without the node field every
	// pair here would be equal.
	for i := 0; i <= epochSeqMax; i++ {
		ea, err := a.Next(t.Context())
		require.NoError(t, err)
		eb, err := b.Next(t.Context())
		require.NoError(t, err)
		require.NotEqual(t, ea, eb, "two gates minted the same epoch at mint %d", i)
	}
}

func TestConcurrentMintsAreAllDistinct(t *testing.T) {
	m := mustEpochs(1)
	frozen(m, time.UnixMilli(1_800_000_000_000))

	const workers, each = 8, 200
	out := make(chan uint64, workers*each)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range each {
				e, err := m.Next(t.Context())
				assert.NoError(t, err)
				out <- e
			}
		})
	}
	wg.Wait()
	close(out)

	seen := make(map[uint64]bool, workers*each)
	for e := range out {
		require.False(t, seen[e], "concurrent mints produced a duplicate epoch")
		seen[e] = true
	}
	assert.Len(t, seen, workers*each)
}

func TestAGateNeedsANodeIdThatFits(t *testing.T) {
	for _, node := range []config.NodeID{0, epochNodeMax + 1, 5000} {
		_, err := NewEpochMinterWith(node, newCeilingMeta(), memOptions(newMemFS()))
		assert.Error(t, err, "node id %d should be refused", node)
	}
	_, err := NewEpochMinterWith(epochNodeMax, newCeilingMeta(), memOptions(newMemFS()))
	assert.NoError(t, err)
}

func TestAWriteWithoutAMinterFailsRatherThanGuessing(t *testing.T) {
	var m *EpochMinter
	_, err := m.Next(t.Context())
	assert.ErrorIs(t, err, errNoEpochMinter)
}

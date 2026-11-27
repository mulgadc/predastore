package blob_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/blob/engine"
	"github.com/mulgadc/predastore/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func heldReq(epoch uint64, body []byte) blob.PutRequest {
	return blob.PutRequest{Key: epochKey(), Index: epochTestShardIndex, Size: int64(len(body)), Epoch: epoch}
}

func shardAt(epoch uint64) blob.CommitRequest {
	return blob.CommitRequest{Key: epochKey(), Index: epochTestShardIndex, Epoch: epoch}
}

// A held put answers Registered before its body and Holding after it, and the
// row it prepares commits like any other.
func TestHeldPutRegistersThenHolds(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()
	body := []byte("held generation")

	p, err := c.OpenHeld(ctx, epochServerNode, heldReq(1, body))
	require.NoError(t, err)
	resp, err := p.Send(ctx, bytes.NewReader(body))
	require.NoError(t, err)
	assert.True(t, resp.Holding, "a held put must confirm the row it prepared is held")

	require.NoError(t, commit(t, c, 1))
	got, err := get(t, c, 1)
	require.NoError(t, err)
	assert.Equal(t, body, got)
}

// An abort that reaches a held writer before its row exists hears Open, and
// the body sent after it prepares nothing. A later abort confirms nothing is
// left, so the caller learns when undo is complete.
func TestAbortDuringAnOpenHeldWriterLeavesNoRow(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()
	body := []byte("aborted before its body")

	p, err := c.OpenHeld(ctx, epochServerNode, heldReq(1, body))
	require.NoError(t, err)

	err = c.Abort(ctx, epochServerNode, shardAt(1))
	require.ErrorIs(t, err, blob.ErrWriterOpen)

	_, err = p.Send(ctx, bytes.NewReader(body))
	require.Error(t, err, "a held write aborted while open must not report a prepare")

	// The client can see its stream cut before the node has ended the writer,
	// so the confirming abort may still find it open for a moment.
	require.Eventually(t, func() bool {
		return c.Abort(ctx, epochServerNode, shardAt(1)) == nil
	}, 5*time.Second, 10*time.Millisecond, "once the writer has ended, abort must answer that nothing is open")
	require.ErrorIs(t, commit(t, c, 1), blob.ErrNotPrepared)
}

// A second held put of the same shard and epoch is refused before it has a
// writer, so it cannot prepare over the first or drop the first one's row.
func TestADuplicateHeldPutLeavesTheFirstIntact(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()
	body := []byte("the first held writer")

	first, err := c.OpenHeld(ctx, epochServerNode, heldReq(1, body))
	require.NoError(t, err)
	_, err = c.OpenHeld(ctx, epochServerNode, heldReq(1, body))
	require.Error(t, err, "a second held put of an open shard must be refused")
	require.NotErrorIs(t, err, blob.ErrHoldUnsupported, "the refusal must be answered, not timed out")

	resp, err := first.Send(ctx, bytes.NewReader(body))
	require.NoError(t, err)
	assert.True(t, resp.Holding)
	require.NoError(t, commit(t, c, 1))
	got, err := get(t, c, 1)
	require.NoError(t, err)
	assert.Equal(t, body, got)
}

// gatedStore holds a held writer's creation until released, as a node slow to
// register does. Its Abort always fails, as a node that crashes before any
// abort lands, so only a writer that prepares nothing leaves no row.
type gatedStore struct {
	*engine.Store

	gate  chan struct{}
	ended chan string
}

func (s *gatedStore) AppendHeld(key [32]byte, index uint32, size int64, epoch uint64) (engine.Writer, error) {
	<-s.gate
	w, err := s.Store.AppendHeld(key, index, size, epoch)
	if err != nil {
		return nil, err
	}
	return &endingWriter{Writer: w, ended: s.ended}, nil
}

func (s *gatedStore) Abort([32]byte, uint32, uint64) error {
	return errors.New("node crashed before the abort")
}

// endingWriter reports how the server ended a writer.
type endingWriter struct {
	engine.Writer

	ended chan string
}

func (w *endingWriter) Close() error {
	err := w.Writer.Close()
	w.ended <- "close"
	return err
}

func (w *endingWriter) Discard() error {
	err := w.Writer.Discard()
	w.ended <- "discard"
	return err
}

// A node that registers after the gate stops waiting gets no body, and its
// writer prepares no row at all, so nothing is left even if no abort ever
// lands. The same wait is what a node that predates held writes meets.
func TestLateRegistrationGetsNoBody(t *testing.T) {
	es, err := engine.Open(t.TempDir(), engine.WithAEAD(storetest.TestAEAD()), engine.WithFreeSpaceWatermark(0, 0))
	require.NoError(t, err)
	t.Cleanup(func() { _ = es.Close() })
	store := &gatedStore{Store: es, gate: make(chan struct{}), ended: make(chan string, 4)}
	c := startStoreNodeWithin(t, store, 200*time.Millisecond)
	ctx := context.Background()
	body := []byte("registered too late")

	_, err = c.OpenHeld(ctx, 1, heldReq(1, body))
	require.ErrorIs(t, err, blob.ErrHoldUnsupported, "OpenHeld must fail when the node does not register")

	close(store.gate)
	select {
	case how := <-store.ended:
		assert.Equal(t, "discard", how, "a writer with no body must be discarded, not prepared")
	case <-time.After(5 * time.Second):
		t.Fatal("the late writer never ended")
	}
	_, err = c.Commit(ctx, 1, blob.CommitRequest{Key: epochKey(), Index: epochTestShardIndex, Epoch: 1})
	require.ErrorIs(t, err, blob.ErrNotPrepared, "a late writer must leave no prepared row")
}

// An abort cuts off a held writer whose body has stalled, so the writer ends
// at once and a later abort confirms nothing is left.
func TestAbortCutsOffAStalledHeldWriter(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()
	body := []byte("a body that never arrives")

	p, err := c.OpenHeld(ctx, epochServerNode, heldReq(1, body))
	require.NoError(t, err)
	t.Cleanup(p.Abandon)

	require.ErrorIs(t, c.Abort(ctx, epochServerNode, shardAt(1)), blob.ErrWriterOpen)
	require.Eventually(t, func() bool {
		return c.Abort(ctx, epochServerNode, shardAt(1)) == nil
	}, 5*time.Second, 10*time.Millisecond, "the stalled writer must end once aborted")
	require.ErrorIs(t, commit(t, c, 1), blob.ErrNotPrepared)
}

// A get that names a retained generation at a position whose live row is gone
// serves that generation, rather than trying to commit it.
func TestGetServesARetainedEpochWithNoLiveRow(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()
	first := []byte("generation one")

	put(t, c, 1, first)
	require.NoError(t, commit(t, c, 1))
	put(t, c, 2, []byte("generation two"))
	require.NoError(t, commit(t, c, 2))

	resp, err := c.DeleteEpoch(ctx, epochServerNode, shardAt(2))
	require.NoError(t, err)
	require.True(t, resp.Deleted)

	got, err := get(t, c, 1)
	require.NoError(t, err)
	assert.Equal(t, first, got)
}

func TestGetServesReleasedDeferredEpochAboveLiveEpoch(t *testing.T) {
	dir := t.TempDir()
	aead := storetest.TestAEAD()
	es, err := engine.Open(dir, engine.WithAEAD(aead), engine.WithFreeSpaceWatermark(0, 0))
	require.NoError(t, err)
	t.Cleanup(func() { _ = es.Close() })
	first := []byte("surviving older index row")
	second := []byte("released generation needed by a reader")
	for i, body := range [][]byte{first, second} {
		w, err := es.Append(epochKey(), epochTestShardIndex, int64(len(body)), uint64(i+1))
		require.NoError(t, err)
		_, err = w.Write(body)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		if i == 0 {
			_, err = es.Commit(epochKey(), epochTestShardIndex, 1)
			require.NoError(t, err)
		}
	}
	require.NoError(t, es.Close())

	recovered, err := engine.Open(dir, engine.WithAEAD(aead),
		engine.WithStartupPrepareRecovery(t.Context(), func(context.Context, [32]byte, uint32, uint64) (bool, error) {
			return false, nil
		}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = recovered.Close() })
	c := startStoreNode(t, recovered)
	require.NoError(t, c.Release(t.Context(), epochServerNode, blob.ReleaseRequest{
		Key: epochKey(), Index: epochTestShardIndex, Epoch: 2,
	}))
	got, err := get(t, c, 2)
	require.NoError(t, err)
	require.Equal(t, second, got)
	stat, err := c.Stat(t.Context(), epochServerNode, blob.StatRequest{Key: epochKey(), Index: epochTestShardIndex})
	require.NoError(t, err)
	require.Equal(t, uint64(1), stat.Epoch)
}

// A row written before epochs carries epoch zero, and DeleteEpoch at zero is
// how a delete reclaims it. It leaves a later generation at another position.
func TestDeleteEpochZeroReclaimsAPreEpochRow(t *testing.T) {
	es, err := engine.Open(t.TempDir(), engine.WithAEAD(storetest.TestAEAD()), engine.WithFreeSpaceWatermark(0, 0))
	require.NoError(t, err)
	t.Cleanup(func() { _ = es.Close() })
	key := epochKey()
	for index, epoch := range map[uint32]uint64{0: 0, 1: 7} {
		w, err := es.Append(key, index, 4, epoch)
		require.NoError(t, err)
		_, err = w.Write([]byte("body"))
		require.NoError(t, err)
		require.NoError(t, w.Close())
		_, err = es.Commit(key, index, epoch)
		require.NoError(t, err)
	}
	c := startStoreNode(t, es)
	ctx := context.Background()

	resp, err := c.DeleteEpoch(ctx, 1, blob.CommitRequest{Key: key, Index: 0, Epoch: 0})
	require.NoError(t, err)
	assert.True(t, resp.Deleted, "epoch zero must reclaim the row written before epochs")
	_, err = c.Stat(ctx, 1, blob.StatRequest{Key: key, Index: 0})
	require.ErrorIs(t, err, blob.ErrNotFound)

	resp, err = c.DeleteEpoch(ctx, 1, blob.CommitRequest{Key: key, Index: 1, Epoch: 0})
	require.NoError(t, err)
	assert.False(t, resp.Deleted, "epoch zero must not match a later generation")
	stat, err := c.Stat(ctx, 1, blob.StatRequest{Key: key, Index: 1})
	require.NoError(t, err)
	assert.Equal(t, uint64(7), stat.Epoch)
}

// closingStore holds a held writer inside Close until released, as a slow
// fsync does, and reports when the close has begun.
type closingStore struct {
	*engine.Store

	entered chan struct{}
	release chan struct{}
}

func (s *closingStore) AppendHeld(key [32]byte, index uint32, size int64, epoch uint64) (engine.Writer, error) {
	w, err := s.Store.AppendHeld(key, index, size, epoch)
	if err != nil {
		return nil, err
	}
	return &closingWriter{Writer: w, store: s}, nil
}

type closingWriter struct {
	engine.Writer

	store *closingStore
}

func (w *closingWriter) Close() error {
	close(w.store.entered)
	<-w.store.release
	return w.Writer.Close()
}

// An abort that reaches a held writer while it is closing waits for the row
// to exist and drops it, rather than answering Open before the row is durable.
func TestAbortDuringAHeldCloseDropsTheRow(t *testing.T) {
	es, err := engine.Open(t.TempDir(), engine.WithAEAD(storetest.TestAEAD()), engine.WithFreeSpaceWatermark(0, 0))
	require.NoError(t, err)
	t.Cleanup(func() { _ = es.Close() })
	store := &closingStore{Store: es, entered: make(chan struct{}), release: make(chan struct{})}
	c := startStoreNode(t, store)
	ctx := context.Background()
	body := []byte("closing when the abort lands")

	p, err := c.OpenHeld(ctx, 1, heldReq(1, body))
	require.NoError(t, err)
	go func() { _, _ = p.Send(ctx, bytes.NewReader(body)) }()
	<-store.entered

	aborted := make(chan error, 1)
	go func() { aborted <- c.Abort(ctx, 1, shardAt(1)) }()
	select {
	case err := <-aborted:
		t.Fatalf("abort answered while the writer was closing: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(store.release)
	select {
	case err := <-aborted:
		require.NoError(t, err, "an abort that waited out the close must confirm the row is gone")
	case <-time.After(5 * time.Second):
		t.Fatal("the abort never answered")
	}
	_, err = c.Commit(ctx, 1, shardAt(1))
	require.ErrorIs(t, err, blob.ErrNotPrepared)
}

// A get for an epoch at a position with no live row is a record whose writer
// has not committed, so the node commits the held row and serves it.
func TestGetOfANewKeyCommitsTheNamedHeldEpoch(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()
	body := []byte("first generation, never committed by its writer")

	p, err := c.OpenHeld(ctx, epochServerNode, heldReq(5, body))
	require.NoError(t, err)
	_, err = p.Send(ctx, bytes.NewReader(body))
	require.NoError(t, err)

	got, err := get(t, c, 5)
	require.NoError(t, err)
	assert.Equal(t, body, got)

	stat, err := c.Stat(ctx, epochServerNode, blob.StatRequest{Key: epochKey(), Index: epochTestShardIndex})
	require.NoError(t, err)
	assert.Equal(t, uint64(5), stat.Epoch, "the get must have committed the named epoch")
}

// A get for an epoch nothing prepared commits nothing, and leaves a prepared
// row at another epoch for its own writer to decide.
func TestGetOfANewKeyAtAnUnpreparedEpochCommitsNothing(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()
	body := []byte("prepared at another epoch")

	p, err := c.OpenHeld(ctx, epochServerNode, heldReq(5, body))
	require.NoError(t, err)
	_, err = p.Send(ctx, bytes.NewReader(body))
	require.NoError(t, err)

	_, err = get(t, c, 6)
	require.ErrorIs(t, err, blob.ErrNotFound)

	_, err = c.Stat(ctx, epochServerNode, blob.StatRequest{Key: epochKey(), Index: epochTestShardIndex})
	require.ErrorIs(t, err, blob.ErrNotFound, "a get for an unprepared epoch must publish nothing")
	require.NoError(t, commit(t, c, 5), "the other epoch must stay prepared for its writer")
}

// DeleteEpoch over the wire removes the named generation and nothing else.
func TestDeleteEpochRemovesOnlyTheNamedEpochOverTheWire(t *testing.T) {
	c := startBlobNode(t)
	ctx := context.Background()

	put(t, c, 1, []byte("generation one"))
	require.NoError(t, commit(t, c, 1))

	resp, err := c.DeleteEpoch(ctx, epochServerNode, shardAt(2))
	require.NoError(t, err)
	assert.False(t, resp.Deleted, "a delete of another epoch must remove nothing")
	got, err := get(t, c, 1)
	require.NoError(t, err)
	assert.Equal(t, []byte("generation one"), got)

	resp, err = c.DeleteEpoch(ctx, epochServerNode, shardAt(1))
	require.NoError(t, err)
	assert.True(t, resp.Deleted)
	_, err = get(t, c, 0)
	require.ErrorIs(t, err, blob.ErrNotFound)

	resp, err = c.DeleteEpoch(ctx, epochServerNode, shardAt(0))
	require.NoError(t, err)
	assert.False(t, resp.Deleted, "epoch zero must match only a row written before epochs")
}

// discardingStore holds a held writer inside Discard, before it lets go of
// its segment, until released.
type discardingStore struct {
	*engine.Store

	entered chan struct{}
	release chan struct{}
}

func (s *discardingStore) AppendHeld(key [32]byte, index uint32, size int64, epoch uint64) (engine.Writer, error) {
	w, err := s.Store.AppendHeld(key, index, size, epoch)
	if err != nil {
		return nil, err
	}
	return &discardingWriter{Writer: w, store: s}, nil
}

type discardingWriter struct {
	engine.Writer

	store *discardingStore
}

func (w *discardingWriter) Discard() error {
	close(w.store.entered)
	<-w.store.release
	return w.Writer.Discard()
}

// An abort confirms a cut-off held writer only once its discard has released
// the segment, so a caller told nothing is left can rely on the space too.
func TestAbortConfirmsOnlyAfterTheDiscardReleases(t *testing.T) {
	es, err := engine.Open(t.TempDir(), engine.WithAEAD(storetest.TestAEAD()), engine.WithFreeSpaceWatermark(0, 0))
	require.NoError(t, err)
	t.Cleanup(func() { _ = es.Close() })
	store := &discardingStore{Store: es, entered: make(chan struct{}), release: make(chan struct{})}
	var released sync.Once
	free := func() { released.Do(func() { close(store.release) }) }
	c := startStoreNode(t, store)
	// After the node's own cleanup is registered, so it runs first and a
	// failed assertion cannot leave the node waiting on the paused discard.
	t.Cleanup(free)
	ctx := context.Background()

	p, err := c.OpenHeld(ctx, 1, heldReq(1, []byte("cut off before its body")))
	require.NoError(t, err)
	t.Cleanup(p.Abandon)
	require.ErrorIs(t, c.Abort(ctx, 1, shardAt(1)), blob.ErrWriterOpen)

	select {
	case <-store.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the cut-off writer never began its discard")
	}
	for range 3 {
		require.ErrorIs(t, c.Abort(ctx, 1, shardAt(1)), blob.ErrWriterOpen,
			"an abort must not confirm while the discard still holds the segment")
	}

	free()
	require.Eventually(t, func() bool {
		return c.Abort(ctx, 1, shardAt(1)) == nil
	}, 5*time.Second, 10*time.Millisecond, "the abort must confirm once the discard has released")
	_, err = c.Commit(ctx, 1, shardAt(1))
	require.ErrorIs(t, err, blob.ErrNotPrepared)
}

// A record can name a held generation that a newer write overtook before it
// committed. A get naming it commits it into the retained namespace and serves
// it; a get naming an epoch nothing holds fails and commits nothing.
func TestGetCommitsAHeldGenerationANewerWriteOvertook(t *testing.T) {
	es, err := engine.Open(t.TempDir(), engine.WithAEAD(storetest.TestAEAD()), engine.WithFreeSpaceWatermark(0, 0))
	require.NoError(t, err)
	t.Cleanup(func() { _ = es.Close() })
	key, index := epochKey(), uint32(epochTestShardIndex)
	held, live := []byte("held generation"), []byte("newer generation")
	prepare := func(epoch uint64, body []byte, hold bool) {
		t.Helper()
		appendFn := es.Append
		if hold {
			appendFn = es.AppendHeld
		}
		w, err := appendFn(key, index, int64(len(body)), epoch)
		require.NoError(t, err)
		_, err = w.Write(body)
		require.NoError(t, err)
		require.NoError(t, w.Close())
	}
	prepare(4, live, false)
	_, err = es.Commit(key, index, 4)
	require.NoError(t, err)
	prepare(3, held, true)

	c := startStoreNode(t, es)
	ctx := context.Background()
	getAt := func(epoch uint64) ([]byte, error) {
		r, err := c.Get(ctx, 1, blob.GetRequest{Key: key, Index: index, RangeStart: -1, RangeEnd: -1, Epoch: epoch})
		if err != nil {
			return nil, err
		}
		defer r.Close()
		return io.ReadAll(r)
	}

	_, err = getAt(2)
	require.ErrorIs(t, err, blob.ErrEpochMismatch, "an epoch with no row must still fail")
	_, err = es.LookupAt(key, index, 3)
	require.ErrorIs(t, err, engine.ErrKeyNotFound, "a get naming another epoch must not commit the held row")

	got, err := getAt(3)
	require.NoError(t, err)
	assert.Equal(t, held, got)

	stat, err := c.Stat(ctx, 1, blob.StatRequest{Key: key, Index: index})
	require.NoError(t, err)
	assert.Equal(t, uint64(4), stat.Epoch, "the newer generation must stay live")
}

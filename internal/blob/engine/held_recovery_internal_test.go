package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// placementAuthority answers which epochs a placement names, as meta would.
type placementAuthority struct {
	mu    sync.Mutex
	named map[uint64]bool
	err   error
}

func (a *placementAuthority) name(epoch uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.named[epoch] = true
}

func (a *placementAuthority) authorize(_ context.Context, _ [32]byte, _ uint32, epoch uint64) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.named[epoch], a.err
}

// restartWith closes a store and opens it again on the same directory, as a
// node restart does. A nil authority opens it with no startup recovery.
func restartWith(t *testing.T, st *Store, dir string, authority *placementAuthority) *Store {
	t.Helper()
	require.NoError(t, st.Close())
	opts := []Option{WithFreeSpaceWatermark(0, 0), WithAEAD(testAEAD(t))}
	if authority != nil {
		opts = append(opts, WithStartupPrepareRecovery(t.Context(), authority.authorize))
	}
	next, err := Open(dir, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = next.Close() })
	return next
}

func deferredExtent(t *testing.T, st *Store, oh [32]byte, idx uint32, epoch uint64) (extent, bool) {
	t.Helper()
	candidate, found, err := st.deferredAt(oh, idx, epoch)
	require.NoError(t, err)
	return candidate.ext, found
}

func requireTombstoned(t *testing.T, st *Store, ext extent) {
	t.Helper()
	require.NoError(t, st.index.View(func(txn *badger.Txn) error {
		_, err := txn.Get(tombstoneKey(ext.SegNum, ext.Off))
		return err
	}), "the dropped extent must be reclaimable")
}

// A held shard that a restart moved aside is dropped by an abort of its own
// epoch. A held shard of another epoch at the same position, and the live
// object, are untouched, and a second restart does not bring the shard back.
func TestAbortRecoveredDropsOnlyTheAbortedEpoch(t *testing.T) {
	st, dir := openTestStore(t)
	oh := [32]byte{0x51}
	previous := bytes.Repeat([]byte{0x01}, 3*KiB)
	putValue(t, st, oh, 0, previous)
	aborted := prepareHeld(t, st, oh, 0, bytes.Repeat([]byte{0x02}, 3*KiB))
	other := prepareHeld(t, st, oh, 0, bytes.Repeat([]byte{0x03}, 3*KiB))

	authority := &placementAuthority{named: map[uint64]bool{}}
	st = restartWith(t, st, dir, authority)
	ext, found := deferredExtent(t, st, oh, 0, aborted)
	require.True(t, found, "setup: the restart must move the unnamed held shard aside")
	_, found = deferredExtent(t, st, oh, 0, other)
	require.True(t, found, "setup: the restart must move the unnamed held shard aside")
	require.NoError(t, st.Abort(oh, 0, aborted))
	_, found = deferredExtent(t, st, oh, 0, aborted)
	require.True(t, found, "setup: a plain abort reaches only the prepared namespace")

	require.NoError(t, st.AbortRecovered(t.Context(), oh, 0, aborted))

	_, found = deferredExtent(t, st, oh, 0, aborted)
	require.False(t, found, "the aborted epoch must not keep its shard")
	requireTombstoned(t, st, ext)
	_, found = deferredExtent(t, st, oh, 0, other)
	require.True(t, found, "an abort must not reach another epoch")
	require.Equal(t, previous, readValue(t, st, oh, 0))

	st = restartWith(t, st, dir, authority)
	_, found = deferredExtent(t, st, oh, 0, aborted)
	require.False(t, found, "a restart must not recover an aborted shard")
	require.Equal(t, previous, readValue(t, st, oh, 0))
}

// An abort never drops a recovered shard that placement names, and it keeps
// the shard when placement cannot answer.
func TestAbortRecoveredKeepsANamedOrUnconfirmedShard(t *testing.T) {
	for _, c := range []struct {
		name    string
		named   bool
		err     error
		wantErr bool
	}{
		{name: "named", named: true},
		{name: "unanswered", err: errors.New("no leader"), wantErr: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			st, dir := openTestStore(t)
			oh := [32]byte{0x52}
			body := bytes.Repeat([]byte{0x04}, 2*KiB)
			epoch := prepareHeld(t, st, oh, 0, body)
			authority := &placementAuthority{named: map[uint64]bool{}}
			st = restartWith(t, st, dir, authority)
			_, found := deferredExtent(t, st, oh, 0, epoch)
			require.True(t, found, "setup: the restart must move the unnamed held shard aside")

			if c.named {
				authority.name(epoch)
			}
			authority.mu.Lock()
			authority.err = c.err
			authority.mu.Unlock()
			err := st.AbortRecovered(t.Context(), oh, 0, epoch)
			if c.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			_, found = deferredExtent(t, st, oh, 0, epoch)
			require.True(t, found, "the abort dropped a shard it could not prove dead")
			if c.named {
				r, err := st.LookupRecoveredAt(t.Context(), oh, 0, epoch, authority.authorize)
				require.NoError(t, err)
				got, err := io.ReadAll(r)
				require.NoError(t, err)
				require.NoError(t, r.Close())
				require.Equal(t, body, got)
			}
		})
	}
}

// A store opened with no placement authority cannot prove a recovered shard
// dead, so the abort fails and keeps it.
func TestAbortRecoveredWithoutAuthorityKeepsTheShard(t *testing.T) {
	st, dir := openTestStore(t)
	oh := [32]byte{0x53}
	epoch := prepareHeld(t, st, oh, 0, bytes.Repeat([]byte{0x05}, 2*KiB))
	st = restartWith(t, st, dir, &placementAuthority{named: map[uint64]bool{}})
	st = restartWith(t, st, dir, nil)

	require.ErrorIs(t, st.AbortRecovered(t.Context(), oh, 0, epoch), errNoRecoveryAuthority)
	_, found := deferredExtent(t, st, oh, 0, epoch)
	require.True(t, found)
}

// A writer that outlives the restart commits its held shard once placement
// names its epoch, and not before. The previous generation stays answerable.
func TestCommitRecoveredPublishesANamedShard(t *testing.T) {
	st, dir := openTestStore(t)
	oh := [32]byte{0x54}
	previous := bytes.Repeat([]byte{0x06}, 3*KiB)
	old := putValue(t, st, oh, 0, previous)
	body := bytes.Repeat([]byte{0x07}, 3*KiB)
	epoch := prepareHeld(t, st, oh, 0, body)
	authority := &placementAuthority{named: map[uint64]bool{}}
	st = restartWith(t, st, dir, authority)
	_, found := deferredExtent(t, st, oh, 0, epoch)
	require.True(t, found, "setup: the restart must move the unnamed held shard aside")
	_, err := st.Commit(oh, 0, epoch)
	require.ErrorIs(t, err, ErrNotPrepared, "setup: a plain commit reaches only the prepared namespace")

	_, err = st.CommitRecovered(t.Context(), oh, 0, epoch)
	require.ErrorIs(t, err, ErrNotPrepared, "an unnamed epoch must not publish")
	_, found = deferredExtent(t, st, oh, 0, epoch)
	require.True(t, found)
	require.Equal(t, previous, readValue(t, st, oh, 0))

	authority.name(epoch)
	published, err := st.CommitRecovered(t.Context(), oh, 0, epoch)
	require.NoError(t, err)
	require.True(t, published)
	require.Equal(t, body, readValue(t, st, oh, 0))
	require.Equal(t, previous, readValueAt(t, st, oh, 0, old))
	_, found = deferredExtent(t, st, oh, 0, epoch)
	require.False(t, found)

	published, err = st.CommitRecovered(t.Context(), oh, 0, epoch)
	require.NoError(t, err)
	require.True(t, published, "a retried commit must report the published epoch")
}

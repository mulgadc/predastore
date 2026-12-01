// The upgrade scenario passes when this probe stops listing a tombstone, so a
// probe that misses a row would report a reclaim that never happened. These
// tests hold it to the prefixes and paging the reaper uses.

package main

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"sort"
	"strings"
	"testing"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/handlers"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeMeta answers ScanFrom over a sorted key space, the way a replica does.
type fakeMeta struct {
	rows  map[string][]byte
	calls int
	err   error
}

func (f *fakeMeta) ScanFrom(_ context.Context, prefix, after string, limit int) ([]meta.Item, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	keys := make([]string, 0, len(f.rows))
	for k := range f.rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []meta.Item
	for _, k := range keys {
		if !strings.HasPrefix(k, prefix) || k <= after {
			continue
		}
		out = append(out, meta.Item{Key: k, Value: f.rows[k]})
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

func encodeInfo(t *testing.T, info handlers.DeletedObjectInfo) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&buf).Encode(info))
	return buf.Bytes()
}

// A legacy row and a scoped row are both owed shards, and the reaper reads
// both prefixes, so the probe must list both. A placement row under the same
// table is not a tombstone and must not be listed.
func TestListTombstonesReadsBothPrefixes(t *testing.T) {
	hash := model.ObjectHash("b", "legacy")
	f := &fakeMeta{rows: map[string][]byte{
		handlers.TableKey(model.TableObjects, handlers.DeletedObjectPrefix+"#aa/b/legacy"): encodeInfo(t,
			handlers.DeletedObjectInfo{Bucket: "b", Key: "legacy", ObjectHash: hash, WriteEpoch: 3}),
		handlers.TableKey(model.TableObjects, handlers.DeletedObjectKey("b", "scoped", hash, 9)): encodeInfo(t,
			handlers.DeletedObjectInfo{Bucket: "b", Key: "scoped", ObjectHash: hash, WriteEpoch: 9}),
		handlers.TableKey(model.TableObjects, string(hash[:])): []byte("placement"),
	}}

	rows, err := listTombstones(context.Background(), f, 16)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, "prefix=deleted: bucket=b key=legacy epoch=3", rows[0].String())
	assert.Equal(t, "prefix=deleted-epoch: bucket=b key=scoped epoch=9", rows[1].String())
}

// A page that comes back full means there may be more, so the listing must
// continue from the last key rather than stop at the first page.
func TestListTombstonesPagesPastAFullPage(t *testing.T) {
	f := &fakeMeta{rows: map[string][]byte{}}
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		f.rows[handlers.TableKey(model.TableObjects, handlers.DeletedObjectPrefix+k)] = encodeInfo(t,
			handlers.DeletedObjectInfo{Bucket: "b", Key: k, WriteEpoch: 1})
	}

	rows, err := listTombstones(context.Background(), f, 2)
	require.NoError(t, err)
	got := make([]string, 0, len(rows))
	for _, r := range rows {
		got = append(got, r.Info.Key)
	}
	assert.Equal(t, []string{"a", "b", "c", "d", "e"}, got)
}

// A row the probe cannot decode is still held by the cluster and can be the
// row the caller waits on, so it fails the listing rather than drop out of it.
func TestListTombstonesFailsOnAnUndecodableRow(t *testing.T) {
	hash := model.ObjectHash("b", "good")
	f := &fakeMeta{rows: map[string][]byte{
		handlers.TableKey(model.TableObjects, handlers.DeletedEpochPrefix+"junk"): []byte("not gob"),
		handlers.TableKey(model.TableObjects, handlers.DeletedObjectKey("b", "good", hash, 9)): encodeInfo(t,
			handlers.DeletedObjectInfo{Bucket: "b", Key: "good", ObjectHash: hash, WriteEpoch: 9}),
	}}

	rows, err := listTombstones(context.Background(), f, 16)
	require.ErrorContains(t, err, "junk")
	assert.Nil(t, rows)
}

// A scan that fails must fail the listing, or an unreachable cluster would
// read as one that holds no tombstone.
func TestListTombstonesFailsWhenTheScanFails(t *testing.T) {
	f := &fakeMeta{err: errors.New("no replica answered")}

	_, err := listTombstones(context.Background(), f, 16)
	require.Error(t, err)
	assert.Equal(t, 1, f.calls)
}

func encodeIntent(t *testing.T, in handlers.Intent) []byte {
	t.Helper()
	row, err := handlers.EncodeIntent(in)
	require.NoError(t, err)
	return row
}

// The conditional scenario waits for this listing to empty, so it must read
// every intent across pages, and name the state and epoch of each one.
func TestListIntentsReadsEveryRowAcrossPages(t *testing.T) {
	f := &fakeMeta{rows: map[string][]byte{}}
	states := []handlers.IntentState{handlers.IntentPending, handlers.IntentCommitted, handlers.IntentAborted}
	for i, state := range states {
		id := handlers.IntentID{Hash: model.ObjectHash("b", "k"), Epoch: uint64(i + 1)}
		f.rows[id.Key()] = encodeIntent(t, handlers.Intent{State: state, Bucket: "b", Key: "k", Nodes: []config.NodeID{3, 6, 9}})
	}
	f.rows[handlers.TableKey(model.TableObjects, "placement")] = []byte("not an intent")

	rows, err := listIntents(context.Background(), f, 2)
	require.NoError(t, err)
	got := make([]string, 0, len(rows))
	for _, r := range rows {
		got = append(got, r.String())
	}
	assert.Equal(t, []string{
		"intent state=pending bucket=b key=k epoch=0000000000000001",
		"intent state=committed bucket=b key=k epoch=0000000000000002",
		"intent state=aborted bucket=b key=k epoch=0000000000000003",
	}, got)
}

// An intent the probe cannot decode is still owed a settlement, so it fails
// the listing rather than let the table read as empty.
func TestListIntentsFailsOnAnUndecodableRow(t *testing.T) {
	id := handlers.IntentID{Hash: model.ObjectHash("b", "k"), Epoch: 7}
	f := &fakeMeta{rows: map[string][]byte{id.Key(): []byte("not json")}}

	rows, err := listIntents(context.Background(), f, 16)
	require.ErrorContains(t, err, "0000000000000007")
	assert.Nil(t, rows)
}

func TestListIntentsFailsWhenTheScanFails(t *testing.T) {
	f := &fakeMeta{err: errors.New("no replica answered")}

	_, err := listIntents(context.Background(), f, 16)
	require.Error(t, err)
}

// A replica list may name only meta nodes of the profile, so a typo cannot
// leave the listing asking nobody or a blob node.
func TestParseReplicasKeepsOnlyDeclaredMetaNodes(t *testing.T) {
	declared := []config.NodeID{2, 5, 8, 11}

	ids, err := parseReplicas("5, 11", declared)
	require.NoError(t, err)
	assert.Equal(t, []config.NodeID{5, 11}, ids)

	_, err = parseReplicas("5,6", declared)
	require.Error(t, err)
	_, err = parseReplicas("5,x", declared)
	require.Error(t, err)
}

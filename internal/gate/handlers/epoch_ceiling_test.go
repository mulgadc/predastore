package handlers

import (
	"bytes"
	"encoding/gob"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const ceilingAt = int64(1_800_000_000_000)

// ceilingMinter is a gate's minter over a shared ceiling store, on a clock the
// test moves. Two of these over one store are one gate before and after a
// restart.
func ceilingMinter(t *testing.T, node config.NodeID, mc EpochMeta, clock *int64) *EpochMinter {
	t.Helper()
	m, err := NewEpochMinterWith(node, mc, EpochMinterOptions{Now: func() time.Time { return time.UnixMilli(*clock) }})
	require.NoError(t, err)
	return m
}

// storedCeiling is the ceiling row of a node, which must be present.
func (c *ceilingMeta) storedCeiling(t *testing.T, node config.NodeID) int64 {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	raw, ok := c.rows[EpochCeilingKey(node)]
	require.True(t, ok, "node %d has no ceiling row", node)
	ms, err := strconv.ParseInt(string(raw), 10, 64)
	require.NoError(t, err)
	return ms
}

func (c *ceilingMeta) counts() (gets, txns int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gets, c.txns
}

func (c *ceilingMeta) put(key string, value []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rows[key] = value
}

func epochMs(e uint64) int64 {
	ms, _, _ := epochParts(e)
	return ms
}

func mustNext(t *testing.T, m *EpochMinter) uint64 {
	t.Helper()
	e, err := m.Next(t.Context())
	require.NoError(t, err)
	return e
}

// A gate that restarts with its clock an hour behind the epochs it issued
// issues only above every one of them, and its row covers what it issues.
func TestARestartWithTheClockAnHourBehindIssuesAboveEveryEarlierEpoch(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	before := ceilingMinter(t, 1, mc, &clock)
	var highest uint64
	for range 50 {
		highest = mustNext(t, before)
		clock += 7
	}

	clock = ceilingAt - time.Hour.Milliseconds()
	after := ceilingMinter(t, 1, mc, &clock)
	for i := range 2000 {
		e := mustNext(t, after)
		require.Greater(t, e, highest, "epoch %d after the restart is not above the epochs before it", i)
		require.LessOrEqual(t, epochMs(e), mc.storedCeiling(t, 1), "epoch %d is above the stored ceiling", i)
	}
}

// Each restart on a frozen clock starts above the ceiling the last process
// reserved, so three restarts in a row issue three rising first epochs.
func TestThreeRestartsOnAFrozenClockEachIssueAboveThePreviousCeiling(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	mustNext(t, ceilingMinter(t, 1, mc, &clock))
	for restart := 1; restart <= 3; restart++ {
		previous := mc.storedCeiling(t, 1)
		first := mustNext(t, ceilingMinter(t, 1, mc, &clock))
		assert.Equal(t, previous+1, epochMs(first), "restart %d did not start above the previous ceiling", restart)
		assert.Equal(t, previous+1+DefaultEpochWindow.Milliseconds(), mc.storedCeiling(t, 1),
			"restart %d did not reserve a window past its first epoch", restart)
	}
}

// A spent sequence at the ceiling's own millisecond borrows the next one,
// which is above the ceiling, so it waits for a reservation that covers it.
func TestASpentSequenceAtTheCeilingIsCoveredByANewReservation(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	m := ceilingMinter(t, 1, mc, &clock)
	mustNext(t, m)
	clock = mc.storedCeiling(t, 1)
	for i := 0; i <= epochSeqMax; i++ {
		mustNext(t, m)
	}
	_, txns := mc.counts()
	require.Equal(t, 1, txns, "setup: the sequence at the ceiling needs no reservation")

	e := mustNext(t, m)

	ms, _, seq := epochParts(e)
	assert.Equal(t, clock+1, ms, "the spent sequence should borrow the next millisecond")
	assert.Zero(t, seq)
	_, txns = mc.counts()
	assert.Equal(t, 2, txns, "the borrowed millisecond is above the ceiling and needs a reservation")
	assert.GreaterOrEqual(t, mc.storedCeiling(t, 1), ms)
}

// A reservation that is refused or whose outcome is unknown, and a read of
// the row that fails, issue no epoch. The next call reads the row again, and
// the epoch it then issues is covered by what the row holds.
func TestAFailedReservationIssuesNoEpoch(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		arm    func(*ceilingMeta)
		reread bool
	}{
		{name: "refused", reread: true, arm: func(c *ceilingMeta) {
			c.txnFault = func() (meta.TxnOutcome, bool) { return meta.TxnRefused, false }
		}},
		{name: "unknown and not applied", reread: true, arm: func(c *ceilingMeta) {
			c.txnFault = func() (meta.TxnOutcome, bool) { return meta.TxnUnknown, false }
		}},
		{name: "unknown and applied", reread: true, arm: func(c *ceilingMeta) {
			c.txnFault = func() (meta.TxnOutcome, bool) { return meta.TxnUnknown, true }
		}},
		{name: "failed read", arm: func(c *ceilingMeta) { c.getErr = errors.New("no leader") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			mc, clock := newCeilingMeta(), ceilingAt
			m := ceilingMinter(t, 1, mc, &clock)
			if c.reread {
				mustNext(t, m)
				clock = mc.storedCeiling(t, 1) + 1
			}
			gets, _ := mc.counts()
			c.arm(mc)

			e, err := m.Next(t.Context())

			require.ErrorIs(t, err, ErrEpochUnavailable)
			assert.Zero(t, e)
			mc.mu.Lock()
			mc.txnFault, mc.getErr = nil, nil
			mc.mu.Unlock()
			next := mustNext(t, m)
			after, _ := mc.counts()
			assert.Greater(t, after, gets, "the next call did not read the row again")
			assert.LessOrEqual(t, epochMs(next), mc.storedCeiling(t, 1))
		})
	}
}

// A row that moved since the minter last wrote it fails the check. The
// minter adopts the stored ceiling when it is the larger, and issues under it
// with no further reservation; when its own is the larger, it tries once
// more against what the row now holds.
func TestAMismatchAdoptsTheStoredCeiling(t *testing.T) {
	t.Parallel()
	t.Run("stored is larger", func(t *testing.T) {
		t.Parallel()
		mc, clock := newCeilingMeta(), ceilingAt
		m := ceilingMinter(t, 1, mc, &clock)
		mustNext(t, m)
		moved := ceilingAt + time.Minute.Milliseconds()
		mc.put(EpochCeilingKey(1), formatCeiling(moved))

		clock = ceilingAt + DefaultEpochWindow.Milliseconds() + 1
		e := mustNext(t, m)
		assert.Equal(t, clock, epochMs(e))
		_, txns := mc.counts()
		assert.Equal(t, 2, txns, "the mismatch should be the only transaction")

		clock = moved
		mustNext(t, m)
		_, txns = mc.counts()
		assert.Equal(t, 2, txns, "an epoch under the adopted ceiling needs no reservation")
		assert.Equal(t, moved, mc.storedCeiling(t, 1))
	})
	t.Run("own is larger", func(t *testing.T) {
		t.Parallel()
		mc, clock := newCeilingMeta(), ceilingAt
		m := ceilingMinter(t, 1, mc, &clock)
		mustNext(t, m)
		mc.put(EpochCeilingKey(1), formatCeiling(ceilingAt-time.Minute.Milliseconds()))

		clock = ceilingAt + DefaultEpochWindow.Milliseconds() + 1
		e := mustNext(t, m)
		_, txns := mc.counts()
		assert.Equal(t, 3, txns, "the mismatch should be followed by one retry")
		assert.Equal(t, epochMs(e)+DefaultEpochWindow.Milliseconds(), mc.storedCeiling(t, 1))
	})
}

// A gate issuing continuously reserves once a window, not once an epoch.
func TestAThousandEpochsInOneWindowSendOneReservation(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	m := ceilingMinter(t, 1, mc, &clock)
	for range 1000 {
		mustNext(t, m)
		clock++
	}
	gets, txns := mc.counts()
	assert.Equal(t, 1, txns)
	assert.Equal(t, 1, gets)
}

// A gate with no row starts above every epoch of its own node that a
// tombstone or an intent names, whichever table holds the largest, and
// ignores the epochs of other nodes. The pages are one row each.
func TestAGateWithNoRowStartsAboveItsEpochsInTombstonesAndIntents(t *testing.T) {
	t.Parallel()
	const node, other = config.NodeID(4), config.NodeID(5)
	epochAt := func(ms int64, n config.NodeID) uint64 {
		return uint64(ms)<<(epochNodeBits+epochSeqBits) | uint64(n)<<epochSeqBits | 3
	}
	tombstone := func(t *testing.T, epoch uint64) []byte {
		var buf bytes.Buffer
		require.NoError(t, gob.NewEncoder(&buf).Encode(DeletedObjectInfo{Bucket: "b", Key: "k", WriteEpoch: epoch}))
		return buf.Bytes()
	}
	intentRow := func(t *testing.T, release uint64) []byte {
		in := Intent{State: IntentAborted, Bucket: "b", Key: "k", Nodes: []config.NodeID{1, 2, 3}, Created: time.UnixMilli(ceilingAt)}
		if release != 0 {
			in.Release = &IntentRelease{Epoch: release, Nodes: []config.NodeID{1, 2, 3}}
		}
		row, err := EncodeIntent(in)
		require.NoError(t, err)
		return row
	}
	place := func(t *testing.T, mc *ceilingMeta, where string, epoch uint64, hash byte) {
		switch where {
		case "deleted-epoch":
			mc.put(TableKey(model.TableObjects, DeletedObjectKey("b", "k", [32]byte{hash}, epoch)), tombstone(t, epoch))
		case "deleted":
			mc.put(TableKey(model.TableObjects, DeletedObjectPrefix+fmt.Sprintf("b/k%d", hash)), tombstone(t, epoch))
		case "intent":
			mc.put(IntentID{Hash: [32]byte{hash}, Epoch: epoch}.Key(), intentRow(t, 0))
		case "intent release":
			mc.put(IntentID{Hash: [32]byte{hash}, Epoch: epochAt(ceilingAt-1, node)}.Key(), intentRow(t, epoch))
		}
	}
	hour := time.Hour.Milliseconds()
	for _, where := range []string{"deleted-epoch", "deleted", "intent", "intent release"} {
		t.Run(where, func(t *testing.T) {
			t.Parallel()
			mc, clock := newCeilingMeta(), ceilingAt
			for i, w := range []string{"deleted-epoch", "deleted", "intent"} {
				place(t, mc, w, epochAt(ceilingAt+hour/2, node), byte(10+i))
				place(t, mc, w, epochAt(ceilingAt+5*hour, other), byte(20+i))
			}
			place(t, mc, where, epochAt(ceilingAt+hour, node), 30)
			m := ceilingMinter(t, node, mc, &clock)
			m.seedPg = 1

			first := mustNext(t, m)

			assert.Equal(t, ceilingAt+hour+1, epochMs(first), "the first epoch is not just above the largest of its own")
			assert.Equal(t, epochMs(first)+DefaultEpochWindow.Milliseconds(), mc.storedCeiling(t, node))
		})
	}
}

// A reservation whose ceiling leads the clock by more than a window and a
// millisecond logs the ceiling, every time; one that leads by the window
// alone logs nothing.
func TestAReservationThatLeadsTheClockLogsItsCeiling(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	var buf bytes.Buffer
	logged := func() *slog.Logger { return slog.New(slog.NewTextHandler(&buf, nil)) }

	m := ceilingMinter(t, 1, mc, &clock)
	m.log = logged()
	mustNext(t, m)
	require.Empty(t, buf.String(), "a reservation at the clock logged")

	for range 2 {
		m = ceilingMinter(t, 1, mc, &clock)
		m.log = logged()
		mustNext(t, m)
	}
	assert.Equal(t, 2, bytes.Count(buf.Bytes(), []byte("ceiling_ms=")), "each leading reservation logs once")
	assert.Contains(t, buf.String(), "ceiling_ms="+strconv.FormatInt(mc.storedCeiling(t, 1), 10))
}

// createUpload starts a multipart upload and returns its ID.
func (f handlerFixture) createUpload(t *testing.T, bucket, key string) string {
	t.Helper()
	rr := httptest.NewRecorder()
	CreateMultipartUpload(f.mc, f.cache).ServeHTTP(rr,
		httptest.NewRequest(http.MethodPost, "/"+bucket+"/"+key, nil).WithContext(objectCtx(bucket, key)))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var created InitiateMultipartUploadResult
	require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &created))
	return created.UploadId
}

func (f handlerFixture) uploadPart(bucket, key, uploadID string, part int, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPut,
		fmt.Sprintf("/%s/%s?partNumber=%d&uploadId=%s", bucket, key, part, url.QueryEscape(uploadID)),
		bytes.NewReader(body)).WithContext(objectCtx(bucket, key))
	req.ContentLength = int64(len(body))
	rr := httptest.NewRecorder()
	UploadPart(f.mc, f.bc, f.ring, f.cache, f.cfg).ServeHTTP(rr, req)
	return rr
}

func (f handlerFixture) complete(t *testing.T, bucket, key, uploadID string, etags ...string) *httptest.ResponseRecorder {
	t.Helper()
	parts := make([]MultipartUploadPart, len(etags))
	for i, etag := range etags {
		parts[i] = MultipartUploadPart{PartNumber: i + 1, ETag: etag}
	}
	body, err := xml.Marshal(CompleteMultipartUploadRequest{Parts: parts})
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost,
		fmt.Sprintf("/%s/%s?uploadId=%s", bucket, key, url.QueryEscape(uploadID)), bytes.NewReader(body)).
		WithContext(objectCtx(bucket, key))
	rr := httptest.NewRecorder()
	CompleteMultipartUpload(f.mc, f.bc, f.ring, f.cache, f.cfg).ServeHTTP(rr, req)
	return rr
}

// written is everything the fixture's meta and blob tiers hold.
func (f handlerFixture) written() (map[string][]byte, map[shardID]fakeShard, map[shardID]fakeShard) {
	f.mc.mu.Lock()
	rows := maps.Clone(f.mc.rows)
	f.mc.mu.Unlock()
	f.bc.mu.Lock()
	defer f.bc.mu.Unlock()
	return rows, maps.Clone(f.bc.shards), maps.Clone(f.bc.prepared)
}

// Every write that needs an epoch answers 503 SlowDown when the reservation
// fails, and leaves the meta and blob tiers as they were.
func TestEveryWriteAnswersSlowDownWhenNoEpochIsReserved(t *testing.T) {
	t.Parallel()
	callers := []struct {
		name  string
		setup func(t *testing.T, f handlerFixture) func() *httptest.ResponseRecorder
	}{
		{name: "PutObject", setup: func(_ *testing.T, f handlerFixture) func() *httptest.ResponseRecorder {
			return func() *httptest.ResponseRecorder { return f.put("bucket", "new", []byte("body")) }
		}},
		{name: "CopyObject", setup: func(_ *testing.T, f handlerFixture) func() *httptest.ResponseRecorder {
			return func() *httptest.ResponseRecorder { return f.copy("bucket", "dest", "/bucket/src", nil) }
		}},
		{name: "UploadPart", setup: func(t *testing.T, f handlerFixture) func() *httptest.ResponseRecorder {
			id := f.createUpload(t, "bucket", "mp")
			return func() *httptest.ResponseRecorder { return f.uploadPart("bucket", "mp", id, 1, []byte("part")) }
		}},
		{name: "CompleteMultipartUpload", setup: func(t *testing.T, f handlerFixture) func() *httptest.ResponseRecorder {
			id := f.createUpload(t, "bucket", "mp")
			part := f.uploadPart("bucket", "mp", id, 1, []byte("part"))
			require.Equal(t, http.StatusOK, part.Code, part.Body.String())
			return func() *httptest.ResponseRecorder { return f.complete(t, "bucket", "mp", id, part.Header().Get("ETag")) }
		}},
		{name: "DeleteObject marker", setup: func(_ *testing.T, f handlerFixture) func() *httptest.ResponseRecorder {
			return func() *httptest.ResponseRecorder { return f.del("bucket", "src", "") }
		}},
	}
	for _, how := range []string{"refused", "unknown", "failed read"} {
		for _, c := range callers {
			t.Run(how+"/"+c.name, func(t *testing.T) {
				t.Parallel()
				f := newHandlerFixture()
				createBucket(t, f, "bucket")
				require.Equal(t, http.StatusOK, f.putVersioning(t, "bucket", "Enabled").Code)
				require.Equal(t, http.StatusOK, f.put("bucket", "src", []byte("copy me")).Code)
				call := c.setup(t, f)
				armEpochFailure(f, how)
				rows, shards, prepared := f.written()

				rr := call()

				require.Equal(t, http.StatusServiceUnavailable, rr.Code, rr.Body.String())
				assert.Contains(t, rr.Body.String(), "<Code>SlowDown</Code>")
				gotRows, gotShards, gotPrepared := f.written()
				assert.Equal(t, rows, gotRows, "a meta row changed")
				assert.Equal(t, shards, gotShards, "a shard was committed")
				assert.Equal(t, prepared, gotPrepared, "a shard was prepared")
			})
		}
	}
}

// armEpochFailure moves the fixture's minter past its ceiling, so its next
// epoch needs a reservation, and fails that the named way.
func armEpochFailure(f handlerFixture, how string) {
	m := f.cfg.Epochs
	mc := m.mc.(*ceilingMeta)
	m.mu.Lock()
	m.now = func() time.Time { return time.Now().Add(time.Hour) }
	m.mu.Unlock()
	mc.mu.Lock()
	defer mc.mu.Unlock()
	switch how {
	case "refused":
		mc.txnFault = func() (meta.TxnOutcome, bool) { return meta.TxnRefused, false }
	case "unknown":
		mc.txnFault = func() (meta.TxnOutcome, bool) { return meta.TxnUnknown, true }
	case "failed read":
		m.mu.Lock()
		m.loaded = false
		m.mu.Unlock()
		mc.getErr = errors.New("no leader")
	}
}

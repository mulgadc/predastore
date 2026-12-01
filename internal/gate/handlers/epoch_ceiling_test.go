package handlers

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const ceilingAt = int64(1_800_000_000_000)

// ceilingMinter is a gate's minter over a shared ceiling store and a shared
// node directory, on a clock the test moves. Two of these over one store and
// one directory are one gate before and after a restart.
func ceilingMinter(t *testing.T, node config.NodeID, mc EpochMeta, disk *memFS, clock *int64) *EpochMinter {
	t.Helper()
	opts := memOptions(disk)
	opts.Now = func() time.Time { return time.UnixMilli(*clock) }
	m, err := NewEpochMinterWith(node, mc, opts)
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

// snapshot and restore are a meta backup and its restore.
func (c *ceilingMeta) snapshot() map[string][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.rows)
}

func (c *ceilingMeta) restore(rows map[string][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rows = maps.Clone(rows)
}

func (c *ceilingMeta) setFault(fault func() (meta.TxnOutcome, bool)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.txnFault = fault
}

// fileCeiling is what the node directory's ceiling file holds.
func (m *memFS) fileCeiling(t *testing.T) int64 {
	t.Helper()
	raw, err := m.ReadFile(path.Join("/gate", EpochCeilingFile))
	require.NoError(t, err)
	ms, err := strconv.ParseInt(string(raw), 10, 64)
	require.NoError(t, err)
	return ms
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

// logLines is a logger whose records a test reads back.
func logLines() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

// A gate that restarts with its clock an hour behind the epochs it issued
// issues only above every one of them, and its row and file cover what it issues.
// Verifies: ADR-0003:S7.
func TestS7_ARestartWithTheClockAnHourBehindIssuesAboveEveryEarlierEpoch(t *testing.T) {
	t.Parallel()
	mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
	before := ceilingMinter(t, 1, mc, disk, &clock)
	var highest uint64
	for range 50 {
		highest = mustNext(t, before)
		clock += 7
	}

	disk.crash()
	clock = ceilingAt - time.Hour.Milliseconds()
	after := ceilingMinter(t, 1, mc, disk, &clock)
	for i := range 2000 {
		e := mustNext(t, after)
		require.Greater(t, e, highest, "epoch %d after the restart is not above the epochs before it", i)
		require.LessOrEqual(t, epochMs(e), mc.storedCeiling(t, 1), "epoch %d is above the stored ceiling", i)
		require.LessOrEqual(t, epochMs(e), disk.fileCeiling(t), "epoch %d is above the file ceiling", i)
	}
}

// Each restart on a frozen clock starts above the ceiling the last process
// reserved, so three restarts in a row issue three rising first epochs.
// Verifies: ADR-0003:S7.
func TestS7_ThreeRestartsOnAFrozenClockEachIssueAboveThePreviousCeiling(t *testing.T) {
	t.Parallel()
	mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
	mustNext(t, ceilingMinter(t, 1, mc, disk, &clock))
	for restart := 1; restart <= 3; restart++ {
		disk.crash()
		previous := mc.storedCeiling(t, 1)
		first := mustNext(t, ceilingMinter(t, 1, mc, disk, &clock))
		assert.Equal(t, previous+1, epochMs(first), "restart %d did not start above the previous ceiling", restart)
		assert.Equal(t, previous+1+DefaultEpochWindow.Milliseconds(), mc.storedCeiling(t, 1),
			"restart %d did not reserve a window past its first epoch", restart)
		assert.Equal(t, mc.storedCeiling(t, 1), disk.fileCeiling(t), "restart %d did not keep the file with the row", restart)
	}
}

// A spent sequence at the ceiling's own millisecond borrows the next one,
// which is above the ceiling, so it waits for a reservation that covers it.
func TestASpentSequenceAtTheCeilingIsCoveredByANewReservation(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	m := ceilingMinter(t, 1, mc, newMemFS(), &clock)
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

// A reservation that is refused or whose outcome is unknown, a read of the
// row that fails, and a ceiling file that cannot be written issue no epoch.
// The next call reads the row again, and the epoch it then issues is covered.
func TestAFailedReservationIssuesNoEpoch(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		arm    func(*ceilingMeta, *memFS)
		reread bool
	}{
		{name: "refused", reread: true, arm: func(c *ceilingMeta, _ *memFS) {
			c.setFault(func() (meta.TxnOutcome, bool) { return meta.TxnRefused, false })
		}},
		{name: "unknown and not applied", reread: true, arm: func(c *ceilingMeta, _ *memFS) {
			c.setFault(func() (meta.TxnOutcome, bool) { return meta.TxnUnknown, false })
		}},
		{name: "unknown and applied", reread: true, arm: func(c *ceilingMeta, _ *memFS) {
			c.setFault(func() (meta.TxnOutcome, bool) { return meta.TxnUnknown, true })
		}},
		{name: "failed read", arm: func(c *ceilingMeta, _ *memFS) { c.getErr = errors.New("no leader") }},
		{name: "file not written", arm: func(_ *ceilingMeta, d *memFS) { d.writeErr = errors.New("disk full") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
			m := ceilingMinter(t, 1, mc, disk, &clock)
			if c.reread {
				mustNext(t, m)
				clock = mc.storedCeiling(t, 1) + 1
			}
			gets, _ := mc.counts()
			c.arm(mc, disk)

			e, err := m.Next(t.Context())

			require.ErrorIs(t, err, ErrEpochUnavailable)
			assert.Zero(t, e)
			mc.mu.Lock()
			mc.txnFault, mc.getErr = nil, nil
			mc.mu.Unlock()
			disk.writeErr = nil
			next := mustNext(t, m)
			after, _ := mc.counts()
			if c.reread {
				assert.Greater(t, after, gets, "the next call did not read the row again")
			}
			assert.LessOrEqual(t, epochMs(next), mc.storedCeiling(t, 1))
			assert.LessOrEqual(t, epochMs(next), disk.fileCeiling(t))
		})
	}
}

// A ceiling file that cannot be written stops the reservation before it is
// sent, so no row ever stands above the file.
func TestACeilingFileThatCannotBeWrittenSendsNoReservation(t *testing.T) {
	t.Parallel()
	mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
	m := ceilingMinter(t, 1, mc, disk, &clock)
	disk.writeErr = errors.New("disk full")

	_, err := m.Next(t.Context())

	require.ErrorIs(t, err, ErrEpochUnavailable)
	_, txns := mc.counts()
	assert.Zero(t, txns)
	assert.Empty(t, mc.snapshot(), "a row was written")
}

// A row that moved since the minter last wrote it fails the check. The
// minter adopts the stored ceiling when it is the larger, logs it, and issues
// under it with no further reservation; when its own is the larger, it tries
// once more against what the row now holds.
func TestAMismatchAdoptsTheStoredCeiling(t *testing.T) {
	t.Parallel()
	t.Run("stored is larger", func(t *testing.T) {
		t.Parallel()
		mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
		m := ceilingMinter(t, 1, mc, disk, &clock)
		log, buf := logLines()
		m.log = log
		mustNext(t, m)
		moved := ceilingAt + time.Minute.Milliseconds()
		mc.put(EpochCeilingKey(1), formatCeiling(moved))

		clock = ceilingAt + DefaultEpochWindow.Milliseconds() + 1
		e := mustNext(t, m)
		assert.Equal(t, clock, epochMs(e))
		_, txns := mc.counts()
		assert.Equal(t, 2, txns, "the mismatch should be the only transaction")
		assert.Contains(t, buf.String(), "adopted the stored epoch ceiling")
		assert.Contains(t, buf.String(), "ceiling_ms="+strconv.FormatInt(moved, 10))

		clock = moved
		mustNext(t, m)
		_, txns = mc.counts()
		assert.Equal(t, 2, txns, "an epoch under the adopted ceiling needs no reservation")
		assert.Equal(t, moved, mc.storedCeiling(t, 1))
		assert.GreaterOrEqual(t, disk.fileCeiling(t), moved, "the file does not cover an epoch under the adopted ceiling")
	})
	t.Run("own is larger", func(t *testing.T) {
		t.Parallel()
		mc, clock := newCeilingMeta(), ceilingAt
		m := ceilingMinter(t, 1, mc, newMemFS(), &clock)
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
	m := ceilingMinter(t, 1, mc, newMemFS(), &clock)
	for range 1000 {
		mustNext(t, m)
		clock++
	}
	gets, txns := mc.counts()
	assert.Equal(t, 1, txns)
	assert.Equal(t, 1, gets)
}

// Every epoch carries bit 63, and EpochTime reports the millisecond it was
// minted at without it, across a clock step back and forward. An epoch from
// an earlier release, which has no bit 63, still reports its own millisecond.
func TestEveryEpochHasBit63AndEpochTimeReportsItsMillisecond(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	m := ceilingMinter(t, 1, mc, newMemFS(), &clock)
	for i, step := range []int64{0, 1, 999, -time.Hour.Milliseconds(), time.Hour.Milliseconds() + 5, 1} {
		clock += step
		e := mustNext(t, m)
		require.Equal(t, epochMark, e&epochMark, "epoch %d has no bit 63", i)
		require.Equal(t, epochMs(e), EpochTime(e).UnixMilli(), "epoch %d reports another millisecond", i)
		if step >= 0 {
			require.Equal(t, clock, EpochTime(e).UnixMilli(), "epoch %d did not take the clock", i)
		}
	}

	legacy := uint64(ceilingAt)<<epochMsShift | 7<<epochSeqBits | 3
	assert.Equal(t, ceilingAt, EpochTime(legacy).UnixMilli())
}

// A clock at or past 2^43 milliseconds would carry into bit 63, so the
// minter refuses it and reserves nothing; the millisecond before it is issued.
func TestTheMinterRefusesAClockAtBit63(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), int64(1)<<43
	m := ceilingMinter(t, 1, mc, newMemFS(), &clock)

	_, err := m.Next(t.Context())
	require.Error(t, err)
	_, txns := mc.counts()
	assert.Zero(t, txns)

	clock = 1<<43 - 1 - DefaultEpochWindow.Milliseconds()
	e := mustNext(t, m)
	assert.Equal(t, clock, EpochTime(e).UnixMilli())
}

// A gate with no row and no file starts at its clock. An earlier release
// could have issued, at that millisecond or an hour past it, an epoch of any
// node ID, 513 included, and every epoch the gate issues is larger.
// Verifies: ADR-0003:S7.
func TestS7_AGateAtTheClockOfALegacyEpochIssuesALargerEpoch(t *testing.T) {
	t.Parallel()
	hour := time.Hour.Milliseconds()
	for _, node := range []uint64{1, 99, 512, 513, epochNodeMax} {
		for _, lead := range []int64{0, hour} {
			legacy := uint64(ceilingAt+lead)<<epochMsShift | node<<epochSeqBits | epochSeqMax
			mc, clock := newCeilingMeta(), ceilingAt
			m := ceilingMinter(t, 1, mc, newMemFS(), &clock)
			for range epochSeqMax + 2 {
				e := mustNext(t, m)
				require.Greater(t, e, legacy, "node %d, lead %d ms: a new epoch is not above the legacy one", node, lead)
			}
		}
	}
}

// A reservation whose reply is lost applied. The minter reads the row again,
// logs the ceiling it adopts, and a write issues under it. Meta is then
// restored to a copy taken before the reservation, and the gate restarts on
// that copy with its file: it issues above every epoch of the write.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_ALostReplyAndARestoreOfMetaStillIssueAboveTheWrite(t *testing.T) {
	t.Parallel()
	mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
	m := ceilingMinter(t, 1, mc, disk, &clock)
	log, buf := logLines()
	m.log = log
	mustNext(t, m)
	backup := mc.snapshot()

	clock = mc.storedCeiling(t, 1) + 1
	mc.setFault(func() (meta.TxnOutcome, bool) { return meta.TxnUnknown, true })
	_, err := m.Next(t.Context())
	require.ErrorIs(t, err, ErrEpochUnavailable)
	mc.setFault(nil)
	adopted := mc.storedCeiling(t, 1)

	var write []uint64
	for clock <= adopted {
		write = append(write, mustNext(t, m))
		clock += 100
	}
	_, txns := mc.counts()
	require.Equal(t, 2, txns, "setup: the write must issue under the adopted ceiling")
	assert.Contains(t, buf.String(), "adopted the stored epoch ceiling")
	assert.Contains(t, buf.String(), "ceiling_ms="+strconv.FormatInt(adopted, 10))

	mc.restore(backup)
	disk.crash()
	clock = ceilingAt
	after := ceilingMinter(t, 1, mc, disk, &clock)
	first := mustNext(t, after)
	assert.Greater(t, first, slices.Max(write))
}

// A clock steps forward a day, a write issues there, the clock is corrected
// back, and meta is restored to a copy taken before the step. The gate
// restarts on that copy with its file and issues above every epoch of the write.
// Verifies: ADR-0003:S7, ADR-0003:S11.
func TestS7_AClockStepAndARestoreOfMetaStillIssueAboveTheWrite(t *testing.T) {
	t.Parallel()
	mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
	m := ceilingMinter(t, 1, mc, disk, &clock)
	mustNext(t, m)
	backup := mc.snapshot()

	clock += 24 * time.Hour.Milliseconds()
	var write []uint64
	for range 20 {
		write = append(write, mustNext(t, m))
		clock += 400
	}
	clock = ceilingAt + 10

	mc.restore(backup)
	disk.crash()
	after := ceilingMinter(t, 1, mc, disk, &clock)
	first := mustNext(t, after)
	assert.Greater(t, first, slices.Max(write))
}

// The file is written, synced and renamed into place, and its directory
// synced, before each reservation transaction is sent.
func TestTheCeilingFileIsSyncedBeforeTheTransaction(t *testing.T) {
	t.Parallel()
	order := &opLog{}
	mc, disk, clock := newCeilingMeta(), newMemFS(), ceilingAt
	mc.order, disk.order = order, order
	m := ceilingMinter(t, 1, mc, disk, &clock)

	mustNext(t, m)
	clock = mc.storedCeiling(t, 1) + 1
	mustNext(t, m)

	reservation := []string{
		"write+sync " + EpochCeilingFile + ".tmp",
		"rename " + EpochCeilingFile + ".tmp " + EpochCeilingFile,
		"syncdir /gate",
		"txn",
	}
	assert.Equal(t, slices.Concat(reservation, reservation), order.list())
}

// A ceiling file that exists and cannot be read or parsed fails the build of
// the minter, before it reads meta, rather than at the first write.
func TestACorruptCeilingFileStopsTheMinterAtStart(t *testing.T) {
	t.Parallel()
	for name, arm := range map[string]func(*memFS){
		"garbage":    func(d *memFS) { d.files["/gate/"+EpochCeilingFile] = []byte("ceiling") },
		"empty":      func(d *memFS) { d.files["/gate/"+EpochCeilingFile] = nil },
		"negative":   func(d *memFS) { d.files["/gate/"+EpochCeilingFile] = []byte("-5") },
		"unreadable": func(d *memFS) { d.readErr = fs.ErrPermission },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			mc, disk := newCeilingMeta(), newMemFS()
			arm(disk)
			_, err := NewEpochMinterWith(1, mc, memOptions(disk))
			require.Error(t, err)
			gets, txns := mc.counts()
			assert.Zero(t, gets+txns)
		})
	}
	t.Run("on disk", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, EpochCeilingFile), []byte("12x"), 0o600))
		_, err := NewEpochMinter(1, newCeilingMeta(), dir)
		require.ErrorContains(t, err, EpochCeilingFile)
	})
}

// On a real directory, a gate whose meta lost its row starts above the
// ceiling its file kept.
// Verifies: ADR-0003:S7.
func TestS7_ARestartOnAnEmptyMetaStartsAboveTheFileOnDisk(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	clock := ceilingAt
	opts := EpochMinterOptions{Dir: dir, Now: func() time.Time { return time.UnixMilli(clock) }}
	m, err := NewEpochMinterWith(1, newCeilingMeta(), opts)
	require.NoError(t, err)
	before := mustNext(t, m)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "a temporary file was left behind")

	clock = ceilingAt - time.Hour.Milliseconds()
	after, err := NewEpochMinterWith(1, newCeilingMeta(), opts)
	require.NoError(t, err)
	assert.Equal(t, epochMs(before)+DefaultEpochWindow.Milliseconds()+1, epochMs(mustNext(t, after)))
}

// Every ceiling the minter reserves is logged with its value before an epoch
// under it is issued, wherever the clock stands.
func TestEveryReservedCeilingIsLogged(t *testing.T) {
	t.Parallel()
	mc, clock := newCeilingMeta(), ceilingAt
	m := ceilingMinter(t, 1, mc, newMemFS(), &clock)
	log, buf := logLines()
	m.log = log
	for round := range 3 {
		mustNext(t, m)
		ceiling := mc.storedCeiling(t, 1)
		assert.Contains(t, buf.String(), "ceiling_ms="+strconv.FormatInt(ceiling, 10), "round %d", round)
		clock = ceiling + 1
	}
	assert.Equal(t, 3, strings.Count(buf.String(), "reserved an epoch ceiling"))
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

// uploadPartCopy copies source into a part of an upload.
func (f handlerFixture) uploadPartCopy(bucket, key, uploadID string, part int, source string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPut,
		fmt.Sprintf("/%s/%s?partNumber=%d&uploadId=%s", bucket, key, part, url.QueryEscape(uploadID)), nil).
		WithContext(objectCtx(bucket, key))
	req.Header.Set("X-Amz-Copy-Source", source)
	rr := httptest.NewRecorder()
	UploadPartCopy(f.mc, f.bc, f.ring, f.cache, f.cfg).ServeHTTP(rr, req)
	return rr
}

// deleteObjects is a batch delete of keys by a caller allowed every key.
func (f handlerFixture) deleteObjects(t *testing.T, bucket string, keys ...string) DeleteResult {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/"+bucket+"?delete=", strings.NewReader(deleteBody(false, keys...)))
	ctx := WithObjectAuthorizer(WithBucket(req.Context(), model.Bucket{Name: bucket}),
		func(string, string) bool { return true })
	rr := httptest.NewRecorder()
	DeleteObjects(f.mc, f.bc, f.cache, f.cfg).ServeHTTP(rr, req.WithContext(ctx))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var result DeleteResult
	require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &result))
	return result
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
		{name: "UploadPartCopy", setup: func(t *testing.T, f handlerFixture) func() *httptest.ResponseRecorder {
			id := f.createUpload(t, "bucket", "mp")
			return func() *httptest.ResponseRecorder { return f.uploadPartCopy("bucket", "mp", id, 1, "/bucket/src") }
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
	for _, how := range []string{"refused", "unknown", "failed read", "file"} {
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

// A batch delete whose first marker cannot reserve answers 200, with a
// SlowDown entry for that key alone; the key stays readable and listed.
func TestDeleteObjectsReportsSlowDownForAKeyWhoseMarkerCouldNotReserve(t *testing.T) {
	t.Parallel()
	f := newHandlerFixture()
	createBucket(t, f, "bucket")
	require.Equal(t, http.StatusOK, f.putVersioning(t, "bucket", "Enabled").Code)
	bodies := map[string][]byte{"a": []byte("body a"), "b": []byte("body b")}
	for key, body := range bodies {
		require.Equal(t, http.StatusOK, f.put("bucket", key, body).Code)
	}
	armEpochFailure(f, "refused")
	mc := f.cfg.Epochs.mc.(*ceilingMeta)
	var once sync.Once
	mc.setFault(func() (meta.TxnOutcome, bool) {
		outcome := meta.TxnApplied
		once.Do(func() { outcome = meta.TxnRefused })
		return outcome, outcome == meta.TxnApplied
	})

	result := f.deleteObjects(t, "bucket", "a", "b")

	require.Len(t, result.Errors, 1, "%+v", result)
	require.Len(t, result.Deleted, 1, "%+v", result)
	failed, deleted := result.Errors[0], result.Deleted[0]
	assert.Equal(t, "SlowDown", failed.Code)
	assert.True(t, deleted.DeleteMarker)
	assert.NotEqual(t, failed.Key, deleted.Key)
	rr := f.get("bucket", failed.Key)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	assert.Equal(t, bodies[failed.Key], rr.Body.Bytes())
	assert.Equal(t, http.StatusNotFound, f.get("bucket", deleted.Key).Code)
	listing := f.list(t, "bucket")
	require.NotNil(t, listing.Contents)
	require.Len(t, *listing.Contents, 1)
	assert.Equal(t, failed.Key, (*listing.Contents)[0].Key)
}

// A DELETE on a Suspended bucket replaces the null version with a marker. A
// marker that cannot reserve answers 503 SlowDown before anything is removed,
// so the body, the listing and every version stay as they were.
// Verifies: ADR-0003:S7.
func TestS7_ASuspendedDeleteWhoseMarkerCannotReserveRemovesNothing(t *testing.T) {
	t.Parallel()
	f := newHandlerFixture()
	createBucket(t, f, "bucket")
	require.Equal(t, http.StatusOK, f.putVersioning(t, "bucket", "Enabled").Code)
	require.Equal(t, http.StatusOK, f.put("bucket", "k", []byte("versioned")).Code)
	require.Equal(t, http.StatusOK, f.putVersioning(t, "bucket", "Suspended").Code)
	require.Equal(t, http.StatusOK, f.put("bucket", "k", []byte("null version")).Code)
	versions := f.listVersions(t, "bucket")
	require.Len(t, versions.Versions, 2)
	armEpochFailure(f, "refused")

	rr := f.del("bucket", "k", "")

	require.Equal(t, http.StatusServiceUnavailable, rr.Code, rr.Body.String())
	assert.Contains(t, rr.Body.String(), "<Code>SlowDown</Code>")
	got := f.get("bucket", "k")
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())
	assert.Equal(t, []byte("null version"), got.Body.Bytes())
	listing := f.list(t, "bucket")
	require.NotNil(t, listing.Contents)
	assert.Len(t, *listing.Contents, 1)
	after := f.listVersions(t, "bucket")
	assert.Equal(t, versions.Versions, after.Versions)
	assert.Empty(t, after.DeleteMarkers)
	for _, v := range after.Versions {
		assert.Equal(t, http.StatusOK, f.getVersion("bucket", "k", v.VersionId).Code, "version %s", v.VersionId)
	}
}

// armEpochFailure moves the fixture's minter past its ceiling, so its next
// epoch needs a reservation, and fails that the named way.
func armEpochFailure(f handlerFixture, how string) {
	armMinterFailure(f.cfg.Epochs, how)
}

// armMinterFailure is armEpochFailure for one minter. It answers the minter's
// store, so a caller can count the reservations sent.
func armMinterFailure(m *EpochMinter, how string) *ceilingMeta {
	mc := m.mc.(*ceilingMeta)
	m.mu.Lock()
	m.now = func() time.Time { return time.Now().Add(time.Hour) }
	m.mu.Unlock()
	switch how {
	case "refused":
		mc.setFault(func() (meta.TxnOutcome, bool) { return meta.TxnRefused, false })
	case "unknown":
		mc.setFault(func() (meta.TxnOutcome, bool) { return meta.TxnUnknown, true })
	case "failed read":
		m.mu.Lock()
		m.loaded = false
		m.mu.Unlock()
		mc.mu.Lock()
		mc.getErr = errors.New("no leader")
		mc.mu.Unlock()
	case "file":
		disk := m.fs.(*memFS)
		disk.mu.Lock()
		disk.writeErr = errors.New("disk full")
		disk.mu.Unlock()
	}
	return mc
}

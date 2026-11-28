package handlers

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
)

// A write epoch carries the moment the object was written:
//
//	 63                    20 19        10 9         0
//	+------------------------+------------+-----------+
//	|  milliseconds (44)     | node (10)  | seq (10)  |
//	+------------------------+------------+-----------+
//
// The shard path compares it for equality and nothing else, exactly as it did
// when this was eight bytes of crypto/rand, and the milliseconds are what
// LastModified reports. Spending the same eight bytes on both is what makes a
// real modification time cost no storage: the alternative was an mtime field
// beside the epoch, taking the placement record from 27 bytes to 35.
//
// The node id is not decoration. Uniqueness is the one property the shard path
// depends on -- an epoch that repeats for a key lets a surviving shard from an
// older write be accepted as current, and the object reads back as a mixture
// of two writes with nothing recording it. A bare timestamp gives two gates
// writing the same key in the same millisecond the same value, which is the
// contended case rather than a rare one. Including the minting node makes
// uniqueness structural.
const (
	epochSeqBits  = 10
	epochNodeBits = 10
	epochMsBits   = 64 - epochNodeBits - epochSeqBits

	epochSeqMax  = 1<<epochSeqBits - 1
	epochNodeMax = 1<<epochNodeBits - 1
	epochMsMax   = 1<<epochMsBits - 1
)

// epochDriftWarnMs is how far ahead of its own clock the minter may run before
// it says so, and epochWarnEveryMs bounds how often it repeats itself.
const (
	epochDriftWarnMs = 5_000
	epochWarnEveryMs = 60_000
)

var errNoEpochMinter = errors.New("gate config has no epoch minter")

// ErrEpochUnavailable reports that the minter could not confirm a ceiling
// above the epoch it would issue, so it issued none. The write answers 503.
var ErrEpochUnavailable = errors.New("no write epoch could be reserved")

// DefaultEpochWindow is how far past the epoch that crosses it the minter
// raises its ceiling, so a gate writing continuously reserves once a window.
const DefaultEpochWindow = 5 * time.Second

// epochSeedPage bounds each page of the scan that seeds a gate with no row.
const epochSeedPage = 512

// EpochMeta is what the minter needs of meta: leader reads of its ceiling row
// and of the rows that name epochs, and the transaction that raises the row.
type EpochMeta interface {
	LeaderGet(ctx context.Context, key string) ([]byte, error)
	LeaderScanFrom(ctx context.Context, prefix, after string, limit int) ([]meta.Item, error)
	Txn(ctx context.Context, checks []meta.TxnCheck, writes []meta.TxnWrite) (meta.TxnOutcome, []meta.TxnValue, error)
}

var _ EpochMeta = (*meta.Client)(nil)

// EpochMinterOptions tunes a minter. The zero value is production.
type EpochMinterOptions struct {
	// Now is the clock. Nil is time.Now.
	Now func() time.Time
	// Window is how far each reservation raises the ceiling past the epoch
	// that crossed it. Zero is DefaultEpochWindow.
	Window time.Duration
	// ReserveEveryCall sends a reservation for every epoch, to measure one.
	ReserveEveryCall bool
}

// EpochMinter issues write epochs for one gate; two for one node would collide.
// Each epoch is at or below the ceiling row it keeps in meta, and a restarted
// minter starts above that row, so no epoch is issued twice across restarts.
type EpochMinter struct {
	node    uint64
	mc      EpochMeta
	now     func() time.Time
	window  int64
	reserve bool
	log     *slog.Logger
	seedPg  int

	mu         sync.Mutex
	lastMs     int64
	seq        uint64
	lastWarnMs int64

	// started is set once the first read of the row succeeds, and loaded
	// while the minter knows what the row holds: stored, or absent.
	started  bool
	loaded   bool
	ceiling  int64
	stored   int64
	isStored bool
}

// NewEpochMinter builds the production minter for one gate node.
func NewEpochMinter(node config.NodeID, mc EpochMeta) (*EpochMinter, error) {
	return NewEpochMinterWith(node, mc, EpochMinterOptions{})
}

// NewEpochMinterWith builds a minter with a clock, window or reservation
// mode other than production's.
func NewEpochMinterWith(node config.NodeID, mc EpochMeta, opts EpochMinterOptions) (*EpochMinter, error) {
	if node == 0 || uint64(node) > epochNodeMax {
		return nil, fmt.Errorf("gate node id %d does not fit in %d bits", node, epochNodeBits)
	}
	if mc == nil {
		return nil, errors.New("an epoch minter needs a meta client for its ceiling")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	window := opts.Window
	if window <= 0 {
		window = DefaultEpochWindow
	}

	return &EpochMinter{
		node: uint64(node), mc: mc, now: now, window: window.Milliseconds(),
		reserve: opts.ReserveEveryCall, seedPg: epochSeedPage,
	}, nil
}

// EpochCeilingKey is the stored key of a gate node's ceiling row.
func EpochCeilingKey(node config.NodeID) string {
	return TableKey(model.TableEpochCeiling, strconv.FormatUint(uint64(node), 10))
}

// Next issues the next epoch. It never returns a value at or below one it has
// returned, so a clock step costs sequence numbers. An epoch above the ceiling
// waits for one reservation; a failed one answers ErrEpochUnavailable.
func (m *EpochMinter) Next(ctx context.Context) (uint64, error) {
	if m == nil {
		return 0, errNoEpochMinter
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.loaded {
		if err := m.load(ctx); err != nil {
			return 0, fmt.Errorf("%w: %w", ErrEpochUnavailable, err)
		}
	}

	clock := m.now().UnixMilli()
	ms, seq := clock, uint64(0)
	switch {
	case clock > m.lastMs:
	case m.seq < epochSeqMax:
		ms, seq = m.lastMs, m.seq+1
	default:
		// The sequence is spent for this millisecond, so take the next one.
		// Borrowing from the future keeps the minter monotonic without
		// blocking a write on the clock.
		ms, seq = m.lastMs+1, 0
	}

	if ms <= 0 || ms > epochMsMax {
		return 0, fmt.Errorf("write epoch millisecond %d does not fit in %d bits", ms, epochMsBits)
	}
	if ms > m.ceiling || m.reserve {
		if err := m.raise(ctx, ms, clock); err != nil {
			return 0, err
		}
	}

	m.lastMs, m.seq = ms, seq
	m.warnOnDrift(clock)

	return uint64(ms)<<(epochNodeBits+epochSeqBits) | m.node<<epochSeqBits | seq, nil
}

// load reads the ceiling row from the leader. On the first read it also
// places the minter above every epoch an earlier process can have issued.
// Callers hold the lock.
func (m *EpochMinter) load(ctx context.Context) error {
	raw, err := m.mc.LeaderGet(ctx, EpochCeilingKey(config.NodeID(m.node)))
	switch {
	case err == nil:
		stored, perr := parseCeiling(raw)
		if perr != nil {
			return perr
		}
		m.stored, m.isStored, m.ceiling = stored, true, stored
		if !m.started {
			m.startAbove(stored)
		}
	case errors.Is(err, meta.ErrNotFound):
		if !m.started {
			floor, serr := m.seed(ctx)
			if serr != nil {
				return serr
			}
			m.startAbove(floor)
		}
		m.isStored, m.ceiling = false, m.lastMs
	default:
		return fmt.Errorf("read the epoch ceiling: %w", err)
	}
	m.started, m.loaded = true, true

	return nil
}

// startAbove makes the next epoch take a millisecond after floor.
func (m *EpochMinter) startAbove(floor int64) {
	if floor >= m.lastMs {
		m.lastMs, m.seq = floor, epochSeqMax
	}
}

// seed finds the largest millisecond of this node's epochs that a tombstone
// or an intent names. Only those rows let a reused epoch destroy a write.
func (m *EpochMinter) seed(ctx context.Context) (int64, error) {
	var floor int64
	note := func(epoch uint64) {
		if epoch>>epochSeqBits&epochNodeMax == m.node {
			floor = max(floor, int64(epoch>>(epochNodeBits+epochSeqBits)))
		}
	}
	tombstone := func(item meta.Item) {
		var info DeletedObjectInfo
		if gob.NewDecoder(bytes.NewReader(item.Value)).Decode(&info) == nil {
			note(info.WriteEpoch)
		}
	}
	intent := func(item meta.Item) {
		if id, ok := ParseIntentKey(item.Key); ok {
			note(id.Epoch)
		}
		if in, err := DecodeIntent(item.Value); err == nil && in.Release != nil {
			note(in.Release.Epoch)
		}
	}
	for _, scan := range []struct {
		prefix string
		visit  func(meta.Item)
	}{
		{TableKey(model.TableObjects, DeletedEpochPrefix), tombstone},
		{TableKey(model.TableObjects, DeletedObjectPrefix), tombstone},
		{IntentPrefix, intent},
	} {
		if err := m.pageAll(ctx, scan.prefix, scan.visit); err != nil {
			return 0, err
		}
	}

	return floor, nil
}

// pageAll visits every row under prefix, a leader page at a time.
func (m *EpochMinter) pageAll(ctx context.Context, prefix string, visit func(meta.Item)) error {
	cursor := ""
	for {
		items, err := m.mc.LeaderScanFrom(ctx, prefix, cursor, m.seedPg)
		if err != nil {
			return fmt.Errorf("seed the epoch ceiling from %q: %w", prefix, err)
		}
		for _, item := range items {
			cursor = item.Key
			visit(item)
		}
		if len(items) < m.seedPg {
			return nil
		}
	}
}

// raise moves the stored ceiling to ms plus the window. A mismatch adopts
// the larger of the stored ceiling and the minter's own, and tries once more.
// Callers hold the lock.
func (m *EpochMinter) raise(ctx context.Context, ms, clock int64) error {
	for attempt := 0; ; attempt++ {
		target := max(ms+m.window, m.ceiling)
		check := meta.TxnCheck{Key: []byte(EpochCeilingKey(config.NodeID(m.node))), Absent: !m.isStored}
		if m.isStored {
			check.Value = formatCeiling(m.stored)
		}
		write := meta.TxnWrite{Key: check.Key, Value: formatCeiling(target)}

		outcome, current, err := m.mc.Txn(ctx, []meta.TxnCheck{check}, []meta.TxnWrite{write})
		switch outcome {
		case meta.TxnApplied:
			m.stored, m.isStored, m.ceiling = target, true, target
			if target-clock > m.window+1 {
				m.logger().WarnContext(ctx, "gate: the epoch ceiling leads the clock",
					"node", m.node, "ceiling_ms", target, "lead_ms", target-clock)
			}
			return nil
		case meta.TxnMismatch:
			if attempt > 0 || len(current) != 1 || current[0].Oversized {
				m.loaded = false
				return fmt.Errorf("%w: the ceiling row moved again", ErrEpochUnavailable)
			}
			if current[0].Exists {
				stored, perr := parseCeiling(current[0].Value)
				if perr != nil {
					m.loaded = false
					return fmt.Errorf("%w: %w", ErrEpochUnavailable, perr)
				}
				m.stored, m.isStored = stored, true
				m.ceiling = max(m.ceiling, stored)
			} else {
				m.isStored = false
			}
			if ms <= m.stored && m.isStored && !m.reserve {
				return nil
			}
		default:
			// Refused or unknown: the row can have moved, so read it again.
			m.loaded = false
			if err == nil {
				err = fmt.Errorf("transaction outcome %d", outcome)
			}
			return fmt.Errorf("%w: %w", ErrEpochUnavailable, err)
		}
	}
}

// logger is the minter's own logger when a test set one, else the default.
func (m *EpochMinter) logger() *slog.Logger {
	if m.log != nil {
		return m.log
	}
	return slog.Default()
}

func formatCeiling(ms int64) []byte { return strconv.AppendInt(nil, ms, 10) }

func parseCeiling(raw []byte) (int64, error) {
	ms, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || ms < 0 {
		return 0, fmt.Errorf("malformed epoch ceiling row %q", raw)
	}
	return ms, nil
}

// warnOnDrift reports a minter issuing epochs from further ahead than the
// clock justifies, which is either a write rate past the sequence width or a
// clock that has moved. Callers hold the lock.
func (m *EpochMinter) warnOnDrift(ms int64) {
	drift := m.lastMs - ms
	if drift <= epochDriftWarnMs || m.lastMs-m.lastWarnMs < epochWarnEveryMs {
		return
	}
	m.lastWarnMs = m.lastMs

	m.logger().Warn("gate: write epochs are running ahead of the clock",
		"node", m.node, "drift_ms", drift)
}

// EpochTime is the moment an epoch was minted. Milliseconds are finer than S3
// reports on either surface -- Last-Modified is RFC 1123 seconds and
// ListObjectsV2 is ISO 8601 with milliseconds -- so nothing is lost here.
func EpochTime(epoch uint64) time.Time {
	return time.UnixMilli(int64(epoch >> (epochNodeBits + epochSeqBits))).UTC()
}

package handlers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
)

// A write epoch carries the moment the object was written:
//
//	 63 62                 20 19        10 9         0
//	+--+---------------------+------------+-----------+
//	|1 | milliseconds (43)   | node (10)  | seq (10)  |
//	+--+---------------------+------------+-----------+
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
//
// Bit 63 is the top bit of a 44-bit millisecond field. An earlier minter wrote
// the field as a plain Unix millisecond, which needs only 43 bits until 2248,
// so no earlier epoch has the bit and every epoch issued here orders above it.
const (
	epochSeqBits  = 10
	epochNodeBits = 10
	epochMsBits   = 64 - epochNodeBits - epochSeqBits
	epochMsShift  = epochNodeBits + epochSeqBits

	epochSeqMax  = 1<<epochSeqBits - 1
	epochNodeMax = 1<<epochNodeBits - 1
	epochMsMax   = 1<<(epochMsBits-1) - 1

	epochMark = uint64(1) << 63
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

// EpochCeilingFile is the file in a gate's node directory that holds the
// highest ceiling the gate has tried to reserve. A meta restore cannot lower it.
const EpochCeilingFile = "epochceiling"

// EpochMeta is what the minter needs of meta: a leader read of its ceiling
// row and the transaction that raises it.
type EpochMeta interface {
	LeaderGet(ctx context.Context, key string) ([]byte, error)
	Txn(ctx context.Context, checks []meta.TxnCheck, writes []meta.TxnWrite) (meta.TxnOutcome, []meta.TxnValue, error)
}

var _ EpochMeta = (*meta.Client)(nil)

// ceilingFS is the part of a filesystem the ceiling file needs.
type ceilingFS interface {
	MkdirAll(dir string) error
	ReadFile(name string) ([]byte, error)
	// WriteFileSync creates or truncates name, writes data and fsyncs it.
	WriteFileSync(name string, data []byte) error
	Rename(oldpath, newpath string) error
	SyncDir(dir string) error
}

type osCeilingFS struct{}

var _ ceilingFS = osCeilingFS{}

func (osCeilingFS) MkdirAll(dir string) error            { return os.MkdirAll(dir, 0o750) }
func (osCeilingFS) ReadFile(name string) ([]byte, error) { return os.ReadFile(name) }
func (osCeilingFS) Rename(oldpath, newpath string) error { return os.Rename(oldpath, newpath) }

func (osCeilingFS) WriteFileSync(name string, data []byte) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	return errors.Join(f.Sync(), f.Close())
}

func (osCeilingFS) SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// EpochMinterOptions tunes a minter. Dir is required.
type EpochMinterOptions struct {
	// Dir is the gate's node directory, which holds the ceiling file.
	Dir string
	// Now is the clock. Nil is time.Now.
	Now func() time.Time
	// Window is how far each reservation raises the ceiling past the epoch
	// that crossed it. Zero is DefaultEpochWindow.
	Window time.Duration
	// ReserveEveryCall sends a reservation for every epoch, to measure one.
	ReserveEveryCall bool
	// Logger receives every ceiling the minter writes or adopts. Nil is the
	// default logger.
	Logger *slog.Logger

	fs ceilingFS
}

// EpochMinter issues write epochs for one gate; two for one node would collide.
// Each epoch is at or below the ceiling row it keeps in meta and the ceiling in
// its file, and a restarted minter starts above both.
type EpochMinter struct {
	node    uint64
	mc      EpochMeta
	now     func() time.Time
	window  int64
	reserve bool
	log     *slog.Logger
	fs      ceilingFS
	dir     string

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
	// file is the ceiling the file holds, which is never lowered.
	file int64
}

// NewEpochMinter builds the production minter for one gate node, whose
// ceiling file is in dir.
func NewEpochMinter(node config.NodeID, mc EpochMeta, dir string) (*EpochMinter, error) {
	return NewEpochMinterWith(node, mc, EpochMinterOptions{Dir: dir})
}

// NewEpochMinterWith builds a minter with a clock, window or reservation
// mode other than production's. It reads the ceiling file, and a file that
// exists but cannot be read or parsed fails the build.
func NewEpochMinterWith(node config.NodeID, mc EpochMeta, opts EpochMinterOptions) (*EpochMinter, error) {
	if node == 0 || uint64(node) > epochNodeMax {
		return nil, fmt.Errorf("gate node id %d does not fit in %d bits", node, epochNodeBits)
	}
	if mc == nil {
		return nil, errors.New("an epoch minter needs a meta client for its ceiling")
	}
	if opts.Dir == "" {
		return nil, errors.New("an epoch minter needs a node directory for its ceiling file")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	window := opts.Window
	if window <= 0 {
		window = DefaultEpochWindow
	}
	fsys := opts.fs
	if fsys == nil {
		fsys = osCeilingFS{}
	}

	m := &EpochMinter{
		node: uint64(node), mc: mc, now: now, window: window.Milliseconds(),
		reserve: opts.ReserveEveryCall, log: opts.Logger, fs: fsys, dir: opts.Dir,
	}
	if err := fsys.MkdirAll(opts.Dir); err != nil {
		return nil, fmt.Errorf("create the epoch ceiling directory %s: %w", opts.Dir, err)
	}
	raw, err := fsys.ReadFile(m.filePath())
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, fmt.Errorf("read the epoch ceiling file %s: %w", m.filePath(), err)
	default:
		ms, perr := parseCeiling(bytes.TrimSpace(raw))
		if perr != nil {
			return nil, fmt.Errorf("epoch ceiling file %s: %w", m.filePath(), perr)
		}
		m.file = ms
		m.startAbove(ms)
		m.logger().Info("gate: read the epoch ceiling file", "node", m.node, "ceiling_ms", ms)
	}

	return m, nil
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
		return 0, fmt.Errorf("write epoch millisecond %d does not fit in %d bits", ms, epochMsBits-1)
	}
	if ms > m.ceiling || m.reserve {
		if err := m.raise(ctx, ms, clock); err != nil {
			return 0, err
		}
	}
	// An adopted ceiling can stand above the file, which must cover every epoch.
	if ms > m.file {
		if err := m.writeFile(m.ceiling); err != nil {
			return 0, fmt.Errorf("%w: %w", ErrEpochUnavailable, err)
		}
	}

	m.lastMs, m.seq = ms, seq
	m.warnOnDrift(clock)

	return epochMark | uint64(ms)<<epochMsShift | m.node<<epochSeqBits | seq, nil
}

// load reads the ceiling row from the leader. On the first read it also
// places the minter above the row. Callers hold the lock.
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
		m.logger().InfoContext(ctx, "gate: adopted the stored epoch ceiling",
			"node", m.node, "ceiling_ms", stored, "file_ms", m.file)
	case errors.Is(err, meta.ErrNotFound):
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

func (m *EpochMinter) filePath() string { return filepath.Join(m.dir, EpochCeilingFile) }

// writeFile raises the ceiling file to ms through a synced rename. It never
// lowers the file. Callers hold the lock.
func (m *EpochMinter) writeFile(ms int64) error {
	if ms <= m.file {
		return nil
	}
	path := m.filePath()
	tmp := path + ".tmp"
	if err := m.fs.WriteFileSync(tmp, formatCeiling(ms)); err != nil {
		return fmt.Errorf("write the epoch ceiling file: %w", err)
	}
	if err := m.fs.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename the epoch ceiling file: %w", err)
	}
	if err := m.fs.SyncDir(m.dir); err != nil {
		return fmt.Errorf("sync the epoch ceiling directory: %w", err)
	}
	m.file = ms
	return nil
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

		// The file goes first, so a restore of meta can never leave it below
		// a ceiling the row once held.
		if err := m.writeFile(target); err != nil {
			return fmt.Errorf("%w: %w", ErrEpochUnavailable, err)
		}
		outcome, current, err := m.mc.Txn(ctx, []meta.TxnCheck{check}, []meta.TxnWrite{write})
		switch outcome {
		case meta.TxnApplied:
			m.stored, m.isStored, m.ceiling = target, true, target
			m.logger().InfoContext(ctx, "gate: reserved an epoch ceiling",
				"node", m.node, "ceiling_ms", target, "lead_ms", target-clock)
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
				m.logger().InfoContext(ctx, "gate: adopted the stored epoch ceiling",
					"node", m.node, "ceiling_ms", m.ceiling, "stored_ms", stored)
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

// logger is the minter's own logger when one was set, else the default.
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
	return time.UnixMilli(int64((epoch &^ epochMark) >> epochMsShift)).UTC()
}

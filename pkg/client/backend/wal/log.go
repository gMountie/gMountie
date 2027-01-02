// Package wal provides a durable, ordered, sequence-numbered op-log per
// (identity, volume). Append assigns the next monotone seq, persists durably
// before returning, and survives process restarts — the seq continues above the
// highest seq seen before the crash. Replay/Truncate/Prefix support WAL-replay
// and prefix-ack workflows.
//
// The backing store is an embedded bbolt database. One bucket ("ops") maps
// big-endian uint64 seq → JSON-encoded Op. A second internal bucket ("meta")
// persists the high-water seq so that a full-truncate-then-reopen cannot reset
// the sequence counter back to 1 and silently reuse low seqs.
package wal

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	bolt "go.etcd.io/bbolt"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/utils/log"
	"go.uber.org/zap"
)

// OpKind identifies the filesystem operation recorded in the WAL.
type OpKind uint8

const (
	OpWrite       OpKind = 1
	OpCreate      OpKind = 2
	OpSetAttr     OpKind = 3
	OpMkdir       OpKind = 4
	OpRename      OpKind = 5
	OpUnlink      OpKind = 6
	OpRmdir       OpKind = 7
	OpSymlink     OpKind = 8
	OpSetXAttr    OpKind = 9
	OpRemoveXAttr OpKind = 10
)

// String names the op kind (for `gmountie wal status` and logs).
func (k OpKind) String() string {
	switch k {
	case OpWrite:
		return "write"
	case OpCreate:
		return "create"
	case OpSetAttr:
		return "setattr"
	case OpMkdir:
		return "mkdir"
	case OpRename:
		return "rename"
	case OpUnlink:
		return "unlink"
	case OpRmdir:
		return "rmdir"
	case OpSymlink:
		return "symlink"
	case OpSetXAttr:
		return "setxattr"
	case OpRemoveXAttr:
		return "removexattr"
	}
	return fmt.Sprintf("op(%d)", uint8(k))
}

// Op is a single WAL entry. Seq is assigned by Append and must not be set by
// callers — Append overwrites it with the assigned monotone sequence number.
//
// SetAttr fields: Valid carries the FATTR_* bitmask (backend.FATTR_MODE,
// FATTR_UID, FATTR_GID, FATTR_SIZE, FATTR_ATIME, FATTR_MTIME). Only fields
// whose FATTR_* bit is set in Valid are meaningful; the rest carry zero.
// Flags is reserved for open-flags on OpCreate (kept separate from the
// FATTR_* valid mask to avoid conflation).
//
// XAttr fields: XattrName/XattrValue/XattrFlags are used by OpSetXAttr and
// OpRemoveXAttr. For OpRemoveXAttr, XattrValue is nil; XattrFlags is unused.
//
// These fields are JSON-encoded in bbolt (local only). No wire change, no proto
// regen — they round-trip through the existing Op encoding purely as local state.
type Op struct {
	Seq     uint64
	Gen     uint64
	Kind    OpKind
	Path    string
	NewPath string
	// File is the file a write was made on, zero if unknown: another client may
	// have given Path to another one by the time the server applies it.
	File   backend.FileID `json:",omitzero"`
	Offset int64
	Data   []byte
	Mode   uint32
	Flags  uint32 // open-flags for OpCreate; NOT the FATTR_* mask

	// SetAttr valid-bitmask and per-field values (FATTR_* bits from backend).
	Valid     uint32
	UID       uint32
	GID       uint32
	Size      uint64
	AtimeSec  int64
	AtimeNsec uint32
	MtimeSec  int64
	MtimeNsec uint32

	// XAttr fields for OpSetXAttr / OpRemoveXAttr.
	XattrName  string
	XattrValue []byte
	XattrFlags uint32
}

var (
	bucketOps  = []byte("ops")
	bucketMeta = []byte("meta")
	keyHiSeq   = []byte("hi_seq")
	keyEpoch   = []byte("wal_epoch")
)

// pendingOp is what the log keeps in memory about an op the server does not have.
type pendingOp struct {
	bytes int // write payload
	file  backend.FileID
	since time.Time
}

// BboltLog is a bbolt-backed WAL Log. Open creates or reopens one.
// BboltLog is safe for concurrent use; bbolt's single-writer serialization
// guarantees gap-free monotone seqs without an additional mutex.
type BboltLog struct {
	db    *bolt.DB
	epoch string // stable per-wal.db UUID, minted on first Open

	// Pending-state counters, so the coordinator never scans the log to
	// learn how much is pending (per fsync / tick / cap check): seeded by one
	// scan at Open, maintained by Append and Truncate.
	statMu  sync.Mutex
	pending map[uint64]pendingOp // by seq: the ops still in the log
	bytes   int64
	lastSeq uint64 // highest seq ever appended

	// Group commit (SetGroupCommit). Appended ops wait in buf — already
	// seq-numbered — and are committed together in one bbolt transaction (one
	// fsync) when the batch fills or commitDelay after its first op, and
	// always before any read of the log (Replay/Prefix/Truncate/Delete/Close),
	// i.e. before every flush, fsync, recall and unmount. A per-op durable
	// commit cost ~12 fsyncs per small file (a tar extract spent most of its
	// time in fdatasync). Trade-off: a client crash loses the last
	// commitDelay of un-fsynced writes (a suffix — never a hole).
	bufMu       sync.Mutex
	buf         []Op
	bufBytes    int
	nextSeq     uint64 // next seq to assign (buffered mode)
	commitDelay time.Duration
	commitOps   int
	commitBytes int
	timer       *time.Timer
	commitErr   error // sticky: a failed commit (ops stay buffered)

	// gone (under statMu) holds removed ops that the disk still has, because a
	// full disk refuses the delete as well. Reads skip them, and the next
	// removal tries again. If the process dies first they are sent once more, and
	// the server's watermark skips them.
	gone map[uint64]struct{}
}

// seqGap is added to the sequence at each start. Ops that a full disk kept out of
// the log may have reached the server all the same, so its watermark can be ahead
// of the log's; a number given twice would be skipped there as already applied.
// There are never more such ops than one commit batch holds.
const seqGap = 1 << 20

// SetGroupCommit enables group commit: appends are committed together when
// maxOps ops or maxBytes payload bytes are buffered, or delay after the first
// buffered op. delay <= 0 restores one durable commit per Append.
func (l *BboltLog) SetGroupCommit(delay time.Duration, maxOps, maxBytes int) {
	l.bufMu.Lock()
	defer l.bufMu.Unlock()
	l.commitDelay, l.commitOps, l.commitBytes = delay, maxOps, maxBytes
}

// Sync commits every buffered op durably. A no-op without group commit.
func (l *BboltLog) Sync() error {
	l.bufMu.Lock()
	defer l.bufMu.Unlock()
	return l.commitLocked()
}

// commitLocked writes the buffered ops in one transaction (caller holds
// bufMu). On failure the ops stay buffered and the error is sticky.
func (l *BboltLog) commitLocked() error {
	if l.timer != nil {
		l.timer.Stop()
		l.timer = nil
	}
	if len(l.buf) == 0 {
		return l.commitErr
	}
	err := l.db.Update(func(tx *bolt.Tx) error {
		ob := tx.Bucket(bucketOps)
		for _, op := range l.buf {
			v, err := json.Marshal(op)
			if err != nil {
				return errors.Wrap(err, "marshal op")
			}
			if err := ob.Put(seqKey(op.Seq), v); err != nil {
				return err
			}
		}
		return storeHiSeq(tx.Bucket(bucketMeta), l.buf[len(l.buf)-1].Seq)
	})
	if err != nil {
		l.commitErr = errors.Wrap(err, "wal group commit")
		log.Log.Error("wal: committing buffered ops failed; they stay buffered and new writes fail",
			zap.Int("ops", len(l.buf)), zap.Error(err))
		return l.commitErr
	}
	l.commitErr = nil
	l.buf = l.buf[:0]
	l.bufBytes = 0
	return nil
}

// appendBuffered is Append under group commit.
func (l *BboltLog) appendBuffered(op Op) (uint64, error) {
	l.bufMu.Lock()
	defer l.bufMu.Unlock()
	if l.commitErr != nil {
		// The log cannot reach its disk: refuse new writes (EIO to the app)
		// rather than buffering without bound; retry the commit first.
		if err := l.commitLocked(); err != nil {
			return 0, err
		}
	}
	op.Seq = l.nextSeq
	l.nextSeq++
	// The op outlives this call (it is marshalled at commit), but Data is the
	// caller's buffer — go-fuse reuses it for the next request. Own a copy, or
	// the batch persists whatever was written into the buffer next.
	op.Data = bytes.Clone(op.Data)
	l.buf = append(l.buf, op)
	l.bufBytes += len(op.Data)
	l.statMu.Lock()
	l.pending[op.Seq] = pendingOp{bytes: len(op.Data), file: op.File, since: time.Now()}
	l.bytes += int64(len(op.Data))
	l.lastSeq = max(l.lastSeq, op.Seq)
	l.statMu.Unlock()
	if (l.commitOps > 0 && len(l.buf) >= l.commitOps) || (l.commitBytes > 0 && l.bufBytes >= l.commitBytes) {
		// A failed commit is sticky and surfaces on the next Append/Sync;
		// this op is assigned and buffered either way.
		_ = l.commitLocked()
		return op.Seq, nil
	}
	if l.timer == nil {
		l.timer = time.AfterFunc(l.commitDelay, func() { _ = l.Sync() })
	}
	return op.Seq, nil
}

// PendingOps is the number of ops in the log.
func (l *BboltLog) PendingOps() int64 {
	l.statMu.Lock()
	defer l.statMu.Unlock()
	return int64(len(l.pending))
}

// PendingSince is when the oldest op in the log was recorded, or when the log was
// opened for one left by an earlier mount. Zero when the log is empty.
func (l *BboltLog) PendingSince() time.Time {
	l.statMu.Lock()
	defer l.statMu.Unlock()
	var oldest time.Time
	for _, op := range l.pending {
		if oldest.IsZero() || op.since.Before(oldest) {
			oldest = op.since
		}
	}
	return oldest
}

// PendingFor reports whether the log has a write on file.
func (l *BboltLog) PendingFor(file backend.FileID) bool {
	l.statMu.Lock()
	defer l.statMu.Unlock()
	for _, op := range l.pending {
		if op.file == file {
			return true
		}
	}
	return false
}

// PendingBytes is the write payload held by the ops in the log.
func (l *BboltLog) PendingBytes() int64 {
	l.statMu.Lock()
	defer l.statMu.Unlock()
	return l.bytes
}

// LastSeq is the highest seq ever appended (0 = none).
func (l *BboltLog) LastSeq() uint64 {
	l.statMu.Lock()
	defer l.statMu.Unlock()
	return l.lastSeq
}

// Epoch returns the stable per-wal.db UUID minted on first Open. The client
// stamps it on every WalOp and DelegationRequest so the server namespaces the
// dedup watermark and the revoked-gen fence per epoch — a fresh wal.db gets a
// fresh epoch and is never dedup-skipped against a prior epoch's watermark.
func (l *BboltLog) Epoch() string { return l.epoch }

// Open opens (or creates) a bbolt-backed WAL log at the given path.
// The database is opened WITHOUT NoSync so that every db.Update commits
// durably (msync+fsync) before returning — the persist-before-ack invariant.
func Open(path string) (*BboltLog, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.Wrap(err, "open wal bbolt")
	}
	var epoch string
	reopened := false
	if err := db.Update(func(tx *bolt.Tx) error {
		if _, e := tx.CreateBucketIfNotExists(bucketOps); e != nil {
			return e
		}
		mb, e := tx.CreateBucketIfNotExists(bucketMeta)
		if e != nil {
			return e
		}
		// Mint a stable per-wal.db epoch on first open; reuse it forever after.
		// A fresh wal.db (new path / wiped cache) gets a fresh epoch so its seq
		// space never collides with a prior epoch's server-side watermark.
		if v := mb.Get(keyEpoch); len(v) > 0 {
			epoch, reopened = string(v), true
			return nil
		}
		epoch = uuid.NewString()
		return mb.Put(keyEpoch, []byte(epoch))
	}); err != nil {
		_ = db.Close()
		return nil, errors.Wrap(err, "create wal buckets")
	}
	opened := time.Now()
	l := &BboltLog{db: db, epoch: epoch, pending: map[uint64]pendingOp{}, gone: map[uint64]struct{}{}}
	ops, err := l.Replay(0)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	for _, op := range ops {
		l.pending[op.Seq] = pendingOp{bytes: len(op.Data), file: op.File, since: opened}
		l.bytes += int64(len(op.Data))
		l.lastSeq = max(l.lastSeq, op.Seq)
	}
	// The next seq continues above both the last op and the persisted
	// high-water (a full truncate must not restart the seq space).
	if err := db.View(func(tx *bolt.Tx) error {
		l.nextSeq = max(l.lastSeq, loadHiSeq(tx.Bucket(bucketMeta))) + 1
		if reopened {
			l.nextSeq += seqGap
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, errors.Wrap(err, "wal read hi_seq")
	}
	return l, nil
}

// Append assigns the next monotone seq to op, persists it durably, and
// returns the assigned seq. The seq is derived inside the writable txn
// (using the max of the last key in ops + the persisted hi_seq watermark),
// so bbolt's single-writer serialization guarantees gap-free monotone seqs
// under concurrent callers without an additional mutex.
func (l *BboltLog) Append(op Op) (uint64, error) {
	l.bufMu.Lock()
	grouped := l.commitDelay > 0
	l.bufMu.Unlock()
	if grouped {
		return l.appendBuffered(op)
	}
	l.bufMu.Lock()
	first := l.nextSeq
	l.bufMu.Unlock()
	var assigned uint64
	err := l.db.Update(func(tx *bolt.Tx) error {
		ob := tx.Bucket(bucketOps)
		mb := tx.Bucket(bucketMeta)

		// Compute next seq as max(last-ops-key, persisted-hi_seq) + 1.
		next := first
		if k, _ := ob.Cursor().Last(); k != nil {
			next = max(next, binary.BigEndian.Uint64(k)+1)
		}
		if hi := loadHiSeq(mb); hi+1 > next {
			next = hi + 1
		}

		op.Seq = next

		v, err := json.Marshal(op)
		if err != nil {
			return errors.Wrap(err, "marshal op")
		}
		if err := ob.Put(seqKey(next), v); err != nil {
			return err
		}
		// Update the persisted high-water seq so a full-truncate cannot
		// reset nextSeq on reopen.
		if err := storeHiSeq(mb, next); err != nil {
			return err
		}
		assigned = next
		return nil
	})
	if err != nil {
		return 0, errors.Wrap(err, "wal Append")
	}
	l.statMu.Lock()
	l.pending[assigned] = pendingOp{bytes: len(op.Data), file: op.File, since: time.Now()}
	l.bytes += int64(len(op.Data))
	l.lastSeq = max(l.lastSeq, assigned)
	l.statMu.Unlock()
	l.bufMu.Lock()
	l.nextSeq = max(l.nextSeq, assigned+1)
	l.bufMu.Unlock()
	return assigned, nil
}

// Replay returns all ops with seq > fromSeq, in ascending seq order.
// fromSeq=0 returns all persisted ops.
// Corrupt entries (unmarshal failures) are skipped with a loud ERROR log;
// their payload is unrecoverable, and downstream ordered-halt will surface
// any knock-on failure.
//
// Ops that a full disk keeps out of the log are included: the server can take
// them all the same.
func (l *BboltLog) Replay(fromSeq uint64) ([]Op, error) {
	unwritten := l.unwritten()
	var out []Op
	err := l.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketOps).Cursor()
		// Seek past fromSeq.
		var k, v []byte
		if fromSeq == 0 {
			k, v = c.First()
		} else {
			// Seek to fromSeq+1.
			k, v = c.Seek(seqKey(fromSeq + 1))
		}
		for ; k != nil; k, v = c.Next() {
			var op Op
			if err := json.Unmarshal(v, &op); err != nil {
				// A corrupt entry must not brick the whole WAL: previously
				// Replay errored here, which wedged every flush (interval,
				// fsync, recall) forever. Skip it LOUDLY — the op's payload is
				// unrecoverable, and the ordered stream downstream will surface
				// any knock-on failure (e.g. a write whose create was lost)
				// through the ordered-halt + loud-loss path.
				log.Log.Error("wal: corrupt WAL entry skipped — this op is lost",
					zap.Uint64("seq", binary.BigEndian.Uint64(k)),
					zap.Error(err))
				continue
			}
			out = append(out, op)
		}
		return nil
	})
	if err != nil {
		return nil, errors.Wrap(err, "wal Replay")
	}
	return l.present(append(out, unwritten...), func(seq uint64) bool { return seq > fromSeq }), nil
}

// unwritten commits the buffered ops and returns the ones that could not be.
func (l *BboltLog) unwritten() []Op {
	l.bufMu.Lock()
	defer l.bufMu.Unlock()
	if l.commitLocked() == nil {
		return nil
	}
	return slices.Clone(l.buf)
}

// present returns the ops that wanted accepts and that are not removed.
func (l *BboltLog) present(ops []Op, wanted func(seq uint64) bool) []Op {
	l.statMu.Lock()
	defer l.statMu.Unlock()
	// An op committed between the two reads is in both.
	slices.SortStableFunc(ops, func(a, b Op) int { return cmp.Compare(a.Seq, b.Seq) })
	ops = slices.CompactFunc(ops, func(a, b Op) bool { return a.Seq == b.Seq })
	return slices.DeleteFunc(ops, func(op Op) bool {
		_, removed := l.gone[op.Seq]
		return removed || !wanted(op.Seq)
	})
}

// Truncate deletes all ops with seq ≤ throughSeq (the acked prefix).
// It does NOT reset the high-water seq, so reopening after a full truncate
// continues the seq above the previous maximum.
//
// The ops are gone for this process even if it returns an error: a full disk can
// refuse the delete (see gone).
func (l *BboltLog) Truncate(throughSeq uint64) error {
	return errors.Wrap(l.remove(func(seq uint64) bool { return seq <= throughSeq }), "wal Truncate")
}

// Delete removes the ops with the given seqs (quarantined out of the log). See
// Truncate about errors.
func (l *BboltLog) Delete(seqs []uint64) error {
	if len(seqs) == 0 {
		return nil
	}
	drop := make(map[uint64]struct{}, len(seqs))
	for _, seq := range seqs {
		drop[seq] = struct{}{}
	}
	return errors.Wrap(l.remove(func(seq uint64) bool { _, ok := drop[seq]; return ok }), "wal Delete")
}

// remove drops the ops that match, wherever they are: the disk, or the buffer
// when the disk is full.
func (l *BboltLog) remove(match func(seq uint64) bool) error {
	l.bufMu.Lock()
	defer l.bufMu.Unlock()
	commitErr := l.commitLocked()
	l.buf = slices.DeleteFunc(l.buf, func(op Op) bool { return match(op.Seq) })
	l.bufBytes = 0
	for _, op := range l.buf {
		l.bufBytes += len(op.Data)
	}
	if len(l.buf) == 0 {
		l.commitErr = nil
	}

	l.statMu.Lock()
	defer l.statMu.Unlock()
	for seq, op := range l.pending {
		if match(seq) {
			l.bytes -= int64(op.bytes)
			delete(l.pending, seq)
			l.gone[seq] = struct{}{}
		}
	}
	err := l.db.Update(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketOps).Cursor()
		var drop [][]byte
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			seq := binary.BigEndian.Uint64(k)
			if _, again := l.gone[seq]; again || match(seq) { // match: a corrupt op is in no counter
				drop = append(drop, k)
			}
		}
		for _, k := range drop {
			if err := tx.Bucket(bucketOps).Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return stderrors.Join(commitErr, err)
	}
	clear(l.gone)
	return nil
}

// Prefix returns all ops with seq ≤ throughSeq, in ascending order; see Replay.
func (l *BboltLog) Prefix(throughSeq uint64) ([]Op, error) {
	ops, err := l.Replay(0)
	return slices.DeleteFunc(ops, func(op Op) bool { return op.Seq > throughSeq }), err
}

// Close closes the underlying bbolt database.
func (l *BboltLog) Close() error {
	syncErr := l.Sync()
	if err := l.db.Close(); err != nil {
		return errors.Wrap(err, "close wal bbolt")
	}
	return syncErr
}

// seqKey encodes seq as a big-endian 8-byte key so bbolt iterates in seq order.
func seqKey(seq uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, seq)
	return b
}

// loadHiSeq reads the persisted hi_seq from the meta bucket. Returns 0 if absent.
func loadHiSeq(mb *bolt.Bucket) uint64 {
	v := mb.Get(keyHiSeq)
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}

// storeHiSeq persists seq as the new hi_seq in the meta bucket.
func storeHiSeq(mb *bolt.Bucket, seq uint64) error {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, seq)
	return mb.Put(keyHiSeq, b)
}

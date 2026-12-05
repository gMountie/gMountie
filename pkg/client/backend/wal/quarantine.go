package wal

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"
)

// QuarantineFile is the per-volume quarantine, next to wal.db.
const QuarantineFile = "wal-quarantine.jsonl"

// QuarantinedOp is a deferred op the server permanently refused (an ordered
// halt that is not a fence nor transient), kept — with its data — instead of
// being discarded.
type QuarantinedOp struct {
	Op      Op        `json:"op"`
	Reason  string    `json:"reason"` // "refused" (the op the server rejected) or "depends" (touches its paths)
	FsError string    `json:"fserr"`  // the server's error for the refused op
	At      time.Time `json:"at"`
}

// Quarantine is the durable record of refused ops and the paths they poison:
// deferral under a poisoned path is refused (the client writes those paths
// synchronously, so errors reach the application) until the quarantine is
// cleared (`gmountie wal status --clear`) and the volume remounted.
type Quarantine struct {
	path  string
	mu    sync.Mutex
	roots []string
	count int // quarantined ops on record
}

// OpenQuarantine loads (or starts) the quarantine at path.
func OpenQuarantine(path string) (*Quarantine, error) {
	q := &Quarantine{path: path}
	entries, err := ReadQuarantine(path)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		q.addRootsLocked(e.Op)
	}
	q.count = len(entries)
	return q, nil
}

// Len returns how many quarantined ops are on record.
func (q *Quarantine) Len() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count
}

func (q *Quarantine) addRootsLocked(op Op) {
	for _, p := range []string{op.Path, op.NewPath} {
		if p != "" {
			q.roots = append(q.roots, p)
		}
	}
}

// Covers reports whether path is at or under a poisoned path.
func (q *Quarantine) Covers(path string) bool {
	if path == "" {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, r := range q.roots {
		if r == path || strings.HasPrefix(path, r+"/") || strings.HasPrefix(r, path+"/") {
			return true
		}
	}
	return false
}

// Add durably appends entries (fsync before return) and poisons their paths.
func (q *Quarantine) Add(entries []QuarantinedOp) error {
	if len(entries) == 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	f, err := os.OpenFile(q.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return errors.Wrap(err, "open wal quarantine")
	}
	enc := json.NewEncoder(f)
	for _, e := range entries {
		if err := enc.Encode(e); err != nil {
			_ = f.Close()
			return errors.Wrap(err, "write wal quarantine")
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return errors.Wrap(err, "sync wal quarantine")
	}
	if err := f.Close(); err != nil {
		return errors.Wrap(err, "close wal quarantine")
	}
	for _, e := range entries {
		q.addRootsLocked(e.Op)
	}
	q.count += len(entries)
	return nil
}

// ReadQuarantine returns the entries of the quarantine file at path (none if
// it does not exist).
func ReadQuarantine(path string) ([]QuarantinedOp, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrap(err, "open wal quarantine")
	}
	defer func() { _ = f.Close() }()
	var out []QuarantinedOp
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<30)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var e QuarantinedOp
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return out, errors.Wrap(err, "parse wal quarantine")
		}
		out = append(out, e)
	}
	return out, errors.Wrap(sc.Err(), "read wal quarantine")
}

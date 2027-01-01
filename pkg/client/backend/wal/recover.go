package wal

import (
	stderrors "errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"time"

	"github.com/pkg/errors"
	bolt "go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"

	"go.gmountie.dev/gmountie/pkg/client/backend"
)

// LogFile is the name of the write log in a volume's cache folder.
const LogFile = "wal.db"

// ErrLogInUse: a running mount has the write log open.
var ErrLogInUse = stderrors.New("the write log is in use by a mount")

// ReadPending returns the writes in the log at path that the server has not
// confirmed, without changing the log. There are none if it does not exist.
func ReadPending(path string) ([]Op, error) {
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true, Timeout: 200 * time.Millisecond})
	if errors.Is(err, bolterrors.ErrTimeout) {
		return nil, ErrLogInUse
	}
	if err != nil {
		return nil, errors.Wrap(err, "open the write log")
	}
	defer func() { _ = db.Close() }()
	l := &BboltLog{db: db, pending: map[uint64]pendingOp{}, gone: map[uint64]struct{}{}}
	return l.Replay(0)
}

// Recovered is what Recover made of a set of ops.
type Recovered struct {
	// Files are complete. Partial ones existed on the server before, and were
	// not emptied: only the parts written through the cache are here, and the
	// rest is empty.
	Files, Partial []string
	// Skipped are ops that mean nothing without the server's copy.
	Skipped []Op
}

// Recover replays ops, in the order they were made, in the folder dir. Nothing is
// written outside of it.
func Recover(ops []Op, dir string) (Recovered, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Recovered{}, err
	}
	defer func() { _ = root.Close() }()
	ops = slices.Clone(ops)
	slices.SortStableFunc(ops, func(a, b Op) int { return int(int64(a.Seq - b.Seq)) })

	r := recovery{root: root, partial: map[string]bool{}}
	var out Recovered
	for _, op := range ops {
		switch err := r.apply(op); {
		case err == nil:
		case errors.Is(err, fs.ErrNotExist), errors.Is(err, fs.ErrExist), errors.Is(err, errServerOnly):
			out.Skipped = append(out.Skipped, op)
		default:
			return out, errors.Wrapf(err, "recover %s of %s", op.Kind, op.Path)
		}
	}
	err = fs.WalkDir(root.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if r.partial[p] {
			out.Partial = append(out.Partial, p)
		} else {
			out.Files = append(out.Files, p)
		}
		return nil
	})
	return out, err
}

// errServerOnly: the op changes something that only the server has.
var errServerOnly = stderrors.New("not in the write log")

type recovery struct {
	root    *os.Root
	partial map[string]bool // files that the ops did not create
}

func (r *recovery) apply(op Op) error {
	p, to := filepath.FromSlash(op.Path), filepath.FromSlash(op.NewPath)
	switch op.Kind {
	case OpMkdir:
		return r.root.MkdirAll(p, 0o700)
	case OpCreate:
		return r.write(p, os.O_TRUNC, func(*os.File) error { delete(r.partial, op.Path); return nil })
	case OpWrite:
		if _, err := r.root.Lstat(p); err != nil {
			r.partial[op.Path] = true
		}
		return r.write(p, 0, func(f *os.File) error { _, err := f.WriteAt(op.Data, op.Offset); return err })
	case OpSymlink:
		if err := r.parent(p); err != nil {
			return err
		}
		return r.root.Symlink(string(op.Data), p)
	case OpUnlink, OpRmdir:
		delete(r.partial, op.Path)
		return r.root.Remove(p)
	case OpRename:
		if err := r.parent(to); err != nil {
			return err
		}
		if err := r.root.Rename(p, to); err != nil {
			return err
		}
		delete(r.partial, op.NewPath)
		for f := range r.partial {
			if rest, ok := cutPath(f, op.Path); ok {
				delete(r.partial, f)
				r.partial[path.Join(op.NewPath, rest)] = true
			}
		}
		return nil
	case OpSetAttr:
		return r.setAttr(p, op)
	default:
		return errServerOnly
	}
}

func (r *recovery) setAttr(p string, op Op) error {
	if op.Valid&backend.FATTR_SIZE != 0 && op.Size == 0 {
		// Emptied: nothing of the server's copy is missing from here on.
		if st, err := r.root.Lstat(p); err != nil || st.Mode().IsRegular() {
			if err := r.write(p, os.O_TRUNC, func(*os.File) error { return nil }); err != nil {
				return err
			}
			delete(r.partial, op.Path)
		}
	}
	if st, err := r.root.Lstat(p); err != nil {
		return err
	} else if st.Mode()&fs.ModeSymlink != 0 {
		return errServerOnly
	}
	if op.Valid&backend.FATTR_SIZE != 0 && op.Size != 0 {
		if err := r.write(p, 0, func(f *os.File) error { return f.Truncate(int64(op.Size)) }); err != nil {
			return err
		}
	}
	if op.Valid&backend.FATTR_MODE != 0 {
		// The owner keeps access: later ops need it, and so does the user.
		keep := fs.FileMode(0o600)
		if st, err := r.root.Lstat(p); err == nil && st.IsDir() {
			keep = 0o700
		}
		if err := r.root.Chmod(p, fs.FileMode(op.Mode&0o777)|keep); err != nil {
			return err
		}
	}
	if op.Valid&backend.FATTR_MTIME != 0 {
		mtime := time.Unix(op.MtimeSec, int64(op.MtimeNsec))
		return r.root.Chtimes(p, mtime, mtime)
	}
	return nil
}

func (r *recovery) write(p string, flags int, fn func(*os.File) error) error {
	if err := r.parent(p); err != nil {
		return err
	}
	f, err := r.root.OpenFile(p, os.O_WRONLY|os.O_CREATE|flags, 0o600)
	if err != nil {
		return err
	}
	return stderrors.Join(fn(f), f.Close())
}

func (r *recovery) parent(p string) error {
	if dir := filepath.Dir(p); dir != "." {
		return r.root.MkdirAll(dir, 0o700)
	}
	return nil
}

// cutPath returns what follows root in p, if p is root or beneath it.
func cutPath(p, root string) (string, bool) {
	if p == root {
		return "", true
	}
	if len(p) > len(root) && p[:len(root)] == root && p[len(root)] == '/' {
		return p[len(root)+1:], true
	}
	return "", false
}

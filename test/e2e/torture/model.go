// Package torture is a model-checked, randomized filesystem torture harness.
//
// A seeded generator produces a stream of VALID filesystem operations against
// an in-memory model of the tree; each operation is executed through a real
// FUSE mount and applied to the model. The mounted view, the views of other
// clients, and finally the server's on-disk tree are compared against the
// model. Any divergence is a coherence or durability bug; the failure report
// carries the seed and the operation log so the run can be replayed exactly.
//
// It is the release gate for client write caching (WAL + delegation): the
// scenarios cover a single writer, two writers, and server crash / graceful
// restarts mid-stream.
package torture

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// node is one entry of the model tree.
type node struct {
	dir    bool
	data   []byte
	link   string // symlink target ("" = not a symlink)
	linked bool   // had several names at some time
}

// model is the expected filesystem state: volume-relative slash paths → node.
// The root ("") is implicit and always a directory.
type model struct {
	m map[string]*node
}

func newModel() *model { return &model{m: map[string]*node{}} }

func (m *model) exists(p string) bool { return p == "" || m.m[p] != nil }

func (m *model) children(dir string) []string {
	var out []string
	for p := range m.m {
		if parent(p) == dir {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

func (m *model) sorted(pred func(string, *node) bool) []string {
	var out []string
	for p, n := range m.m {
		if pred(p, n) {
			out = append(out, p)
		}
	}
	sort.Strings(out) // deterministic choice for a given seed
	return out
}

func parent(p string) string {
	d := path.Dir(p)
	if d == "." {
		return ""
	}
	return d
}

// opKind enumerates the generated operations.
type opKind int

const (
	opMkdir opKind = iota
	opWrite
	opAppend
	opTruncate
	opRenameFile
	opRenameDir
	opUnlink
	opRmdir
	// opRenameOpen renames a file while an fd on it is open, then writes
	// through that fd (log rotation): the bytes must land in the renamed file.
	opRenameOpen
	// opPunch writes through an fd and then punches a hole through the SAME
	// fd: the buffered write must reach the server before the hole.
	opPunch
	// opSymlink creates a symlink (often dangling): its target must read back
	// through a deferred create, and it is renamed and unlinked like a file.
	opSymlink
	// opLink adds a hard link to a file: both names are one file from then on
	// (writes through either show through both; renaming one onto the other
	// does nothing).
	opLink
	numOpKinds
)

func (k opKind) String() string {
	return [...]string{"mkdir", "write", "append", "truncate", "rename-file", "rename-dir", "unlink", "rmdir",
		"rename-open", "punch", "symlink", "link"}[k]
}

// op is one generated operation.
type op struct {
	kind opKind
	p    string // target (or rename source)
	dst  string // rename destination
	data []byte // write/append payload
	size int64  // truncate size; punch length
	off  int64  // punch offset
}

func (o op) String() string {
	switch o.kind {
	case opRenameFile, opRenameDir, opLink:
		return fmt.Sprintf("%s %s -> %s", o.kind, o.p, o.dst)
	case opSymlink:
		return fmt.Sprintf("%s %s (-> %q)", o.kind, o.p, o.dst)
	case opRenameOpen:
		return fmt.Sprintf("%s %s -> %s (+%d bytes via the open fd)", o.kind, o.p, o.dst, len(o.data))
	case opPunch:
		return fmt.Sprintf("%s %s (write %d bytes @0, hole [%d,+%d))", o.kind, o.p, len(o.data), o.off, o.size)
	case opWrite, opAppend:
		return fmt.Sprintf("%s %s (%d bytes)", o.kind, o.p, len(o.data))
	case opTruncate:
		return fmt.Sprintf("%s %s %d", o.kind, o.p, o.size)
	default:
		return fmt.Sprintf("%s %s", o.kind, o.p)
	}
}

// touched returns the paths whose state the op changes (for coherence checks
// on other clients): the target(s) and their parent directories' listings.
func (o op) touched() []string {
	out := []string{o.p}
	if o.kind == opSymlink {
		return out // dst is the link's target, not a path of the tree
	}
	if o.dst != "" {
		out = append(out, o.dst)
	}
	return out
}

// names is a deliberately small namespace so operations collide (overwrite,
// rename-over, recreate-after-delete) often.
var names = []string{"a", "b", "c", "d", "e", "f"}

// gen draws the next valid op for the current model state.
func gen(r *rand.Rand, m *model) op {
	dirs := append([]string{""}, m.sorted(func(_ string, n *node) bool { return n.dir })...)
	files := m.sorted(func(_ string, n *node) bool { return !n.dir && n.link == "" })
	// entries are the non-directories (files and symlinks): what rename-file
	// and unlink act on. Data ops only ever target files.
	entries := m.sorted(func(_ string, n *node) bool { return !n.dir })
	freeIn := func(dir string) (string, bool) {
		start := r.IntN(len(names))
		for i := range names {
			p := path.Join(dir, names[(start+i)%len(names)])
			if !m.exists(p) {
				return p, true
			}
		}
		return "", false
	}
	randBytes := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return b
	}
	payload := func() []byte {
		n := r.IntN(16 << 10)
		if r.IntN(50) == 0 {
			n = (1 << 20) + r.IntN(1<<20) // occasionally cross cache-chunk boundaries
		}
		return randBytes(n)
	}
	for {
		switch k := opKind(r.IntN(int(numOpKinds))); k {
		case opMkdir:
			d := dirs[r.IntN(len(dirs))]
			if strings.Count(d, "/") >= 2 { // keep the tree shallow
				continue
			}
			if p, ok := freeIn(d); ok {
				return op{kind: k, p: p}
			}
		case opWrite:
			d := dirs[r.IntN(len(dirs))]
			if len(files) > 0 && r.IntN(2) == 0 {
				return op{kind: k, p: files[r.IntN(len(files))], data: payload()} // overwrite
			}
			if p, ok := freeIn(d); ok {
				return op{kind: k, p: p, data: payload()}
			}
		case opAppend:
			if len(files) > 0 {
				return op{kind: k, p: files[r.IntN(len(files))], data: randBytes(r.IntN(4096) + 1)}
			}
		case opTruncate:
			if len(files) > 0 {
				f := files[r.IntN(len(files))]
				return op{kind: k, p: f, size: int64(r.IntN(len(m.m[f].data) + 4097))}
			}
		case opRenameFile:
			if len(entries) == 0 {
				continue
			}
			src := entries[r.IntN(len(entries))]
			if r.IntN(2) == 0 && len(entries) > 1 { // rename over an existing file/link
				if dst := entries[r.IntN(len(entries))]; dst != src {
					return op{kind: k, p: src, dst: dst}
				}
				continue
			}
			if dst, ok := freeIn(dirs[r.IntN(len(dirs))]); ok {
				return op{kind: k, p: src, dst: dst}
			}
		case opRenameDir:
			if len(dirs) < 2 {
				continue
			}
			src := dirs[1+r.IntN(len(dirs)-1)]
			dst, ok := freeIn(dirs[r.IntN(len(dirs))])
			if !ok || dst == src || strings.HasPrefix(dst+"/", src+"/") || strings.Count(dst, "/") > 2 {
				continue
			}
			return op{kind: k, p: src, dst: dst}
		case opUnlink:
			if len(entries) > 0 {
				return op{kind: k, p: entries[r.IntN(len(entries))]}
			}
		case opLink:
			if len(files) == 0 {
				continue
			}
			if dst, ok := freeIn(dirs[r.IntN(len(dirs))]); ok {
				return op{kind: k, p: files[r.IntN(len(files))], dst: dst}
			}
		case opSymlink:
			if p, ok := freeIn(dirs[r.IntN(len(dirs))]); ok {
				targets := []string{"../" + names[r.IntN(len(names))], names[r.IntN(len(names))] + "/x", "/abs/" + names[r.IntN(len(names))]}
				return op{kind: k, p: p, dst: targets[r.IntN(len(targets))]}
			}
		case opRenameOpen:
			if len(files) == 0 {
				continue
			}
			if dst, ok := freeIn(dirs[r.IntN(len(dirs))]); ok {
				return op{kind: k, p: files[r.IntN(len(files))], dst: dst, data: randBytes(r.IntN(4096) + 1)}
			}
		case opPunch:
			if len(files) == 0 {
				continue
			}
			f := files[r.IntN(len(files))]
			data := randBytes(r.IntN(8192) + 1)
			n := max(int64(len(m.m[f].data)), int64(len(data)))
			off := r.Int64N(n)
			return op{kind: k, p: f, data: data, off: off, size: 1 + r.Int64N(n-off)}
		case opRmdir:
			var empty []string
			for _, d := range dirs[1:] {
				if len(m.children(d)) == 0 {
					empty = append(empty, d)
				}
			}
			if len(empty) > 0 {
				return op{kind: k, p: empty[r.IntN(len(empty))]}
			}
		}
	}
}

// exec runs o through the filesystem rooted at root.
func exec(root string, o op) error {
	abs := func(p string) string { return filepath.Join(root, filepath.FromSlash(p)) }
	switch o.kind {
	case opMkdir:
		return os.Mkdir(abs(o.p), 0o755)
	case opWrite:
		return os.WriteFile(abs(o.p), o.data, 0o644)
	case opAppend:
		f, err := os.OpenFile(abs(o.p), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		if _, err := f.Write(o.data); err != nil {
			_ = f.Close()
			return err
		}
		return f.Close()
	case opTruncate:
		return os.Truncate(abs(o.p), o.size)
	case opRenameFile, opRenameDir:
		return os.Rename(abs(o.p), abs(o.dst))
	case opUnlink:
		return os.Remove(abs(o.p))
	case opRmdir:
		return os.Remove(abs(o.p))
	case opSymlink:
		return os.Symlink(o.dst, abs(o.p))
	case opLink:
		return os.Link(abs(o.p), abs(o.dst))
	case opRenameOpen:
		f, err := os.OpenFile(abs(o.p), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		if err := os.Rename(abs(o.p), abs(o.dst)); err != nil {
			_ = f.Close()
			return err
		}
		if _, err := f.Write(o.data); err != nil {
			_ = f.Close()
			return err
		}
		return f.Close()
	case opPunch:
		f, err := os.OpenFile(abs(o.p), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		if _, err := f.WriteAt(o.data, 0); err != nil {
			_ = f.Close()
			return err
		}
		if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE|unix.FALLOC_FL_PUNCH_HOLE, o.off, o.size); err != nil {
			_ = f.Close()
			return fmt.Errorf("fallocate: %w", err)
		}
		return f.Close()
	}
	return fmt.Errorf("unknown op %v", o.kind)
}

// apply updates the model for a successfully executed o.
func (m *model) apply(o op) {
	switch o.kind {
	case opMkdir:
		m.m[o.p] = &node{dir: true}
	case opWrite:
		if n := m.m[o.p]; n != nil {
			// O_TRUNC rewrites the existing file in place: every hard-link
			// name of it sees the new contents.
			n.data = append([]byte(nil), o.data...)
			return
		}
		m.m[o.p] = &node{data: append([]byte(nil), o.data...)}
	case opAppend:
		n := m.m[o.p]
		n.data = append(n.data, o.data...)
	case opTruncate:
		n := m.m[o.p]
		if o.size <= int64(len(n.data)) {
			n.data = n.data[:o.size]
		} else {
			n.data = append(n.data, make([]byte, o.size-int64(len(n.data)))...)
		}
	case opRenameFile:
		if m.m[o.dst] == m.m[o.p] {
			return // two names of one file: rename(2) does nothing
		}
		m.m[o.dst] = m.m[o.p]
		delete(m.m, o.p)
	case opLink:
		m.m[o.dst] = m.m[o.p]
		m.m[o.p].linked = true
	case opRenameDir:
		moved := map[string]*node{}
		for p, n := range m.m {
			if p == o.p || strings.HasPrefix(p, o.p+"/") {
				moved[o.dst+strings.TrimPrefix(p, o.p)] = n
				delete(m.m, p)
			}
		}
		for p, n := range moved {
			m.m[p] = n
		}
	case opUnlink, opRmdir:
		delete(m.m, o.p)
	case opSymlink:
		m.m[o.p] = &node{link: o.dst}
	case opRenameOpen:
		n := m.m[o.p]
		delete(m.m, o.p)
		n.data = append(n.data, o.data...)
		m.m[o.dst] = n
	case opPunch:
		n := m.m[o.p]
		if len(o.data) > len(n.data) {
			n.data = append(n.data, make([]byte, len(o.data)-len(n.data))...)
		}
		copy(n.data, o.data)
		end := min(o.off+o.size, int64(len(n.data)))
		for i := o.off; i < end; i++ {
			n.data[i] = 0
		}
	}
}

// snapshot reads the tree under root into a model. ignore filters entries
// that are not part of the workload (e.g. a filesystem's lost+found).
func snapshot(root string) (*model, error) {
	out := newModel()
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		if rel == "." {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			out.m[rel] = &node{dir: true}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			t, err := os.Readlink(p)
			if err != nil {
				return err
			}
			out.m[rel] = &node{link: t}
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out.m[rel] = &node{data: b}
		return nil
	})
	return out, err
}

// diff describes how got differs from want (empty when equal). At most limit
// differences are listed.
func diff(want, got *model, limit int) string {
	var lines []string
	add := func(format string, a ...any) {
		if len(lines) < limit {
			lines = append(lines, fmt.Sprintf(format, a...))
		}
	}
	keys := map[string]bool{}
	for p := range want.m {
		keys[p] = true
	}
	for p := range got.m {
		keys[p] = true
	}
	sorted := make([]string, 0, len(keys))
	for p := range keys {
		sorted = append(sorted, p)
	}
	sort.Strings(sorted)
	for _, p := range sorted {
		w, g := want.m[p], got.m[p]
		switch {
		case w == nil:
			add("unexpected %s", p)
		case g == nil:
			add("missing %s", p)
		case w.dir != g.dir:
			add("%s: want dir=%v, got dir=%v", p, w.dir, g.dir)
		case w.link != g.link:
			add("%s: want symlink %q, got %q", p, w.link, g.link)
		case !w.dir && !bytes.Equal(w.data, g.data):
			first, last := firstDiff(w.data, g.data)
			add("%s: content differs (want %d bytes, got %d bytes; first differing byte %d, last %d)",
				p, len(w.data), len(g.data), first, last)
		}
	}
	return strings.Join(lines, "\n")
}

// firstDiff returns the first and last offsets where a and b differ (over the
// common length; a length mismatch counts from the shorter end).
func firstDiff(a, b []byte) (first, last int) {
	n := min(len(a), len(b))
	first, last = -1, -1
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if len(a) != len(b) {
		if first < 0 {
			first = n
		}
		last = max(len(a), len(b)) - 1
	}
	return first, last
}

// subset returns the model restricted to paths and (for directories) their
// direct listing — used for the per-op coherence check on other clients.
func (m *model) subset(paths []string) *model {
	out := newModel()
	for _, p := range paths {
		if n := m.m[p]; n != nil {
			out.m[p] = n
		}
	}
	return out
}

// gone stands for the content of a name that is still listed but cannot be read:
// the mount has not heard yet that another client deleted it. Counting that as
// deleted let the next op run into the stale name.
func gone(err error) string { return "unreadable: " + err.Error() }

// observe reads exactly paths (and records absence) under root.
func observe(root string, paths []string) *model {
	out := newModel()
	for _, p := range paths {
		abs := filepath.Join(root, filepath.FromSlash(p))
		fi, err := os.Lstat(abs)
		if err != nil {
			continue
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			t, err := os.Readlink(abs)
			if err != nil {
				t = gone(err)
			}
			out.m[p] = &node{link: t}
			continue
		}
		if fi.IsDir() {
			out.m[p] = &node{dir: true}
			continue
		}
		b, err := os.ReadFile(abs)
		if err != nil {
			b = []byte(gone(err))
		}
		out.m[p] = &node{data: b}
	}
	return out
}

// ancestry describes what the mount reports for every ancestor of paths (type
// and inode number) — the first thing to look at when an op fails with
// ENOTDIR/ENOENT on a path the model says is valid.
func ancestry(root string, paths []string) string {
	seen := map[string]bool{}
	var lines []string
	for _, p := range paths {
		for d := p; d != ""; d = parent(d) {
			if seen[d] {
				continue
			}
			seen[d] = true
			fi, err := os.Lstat(filepath.Join(root, filepath.FromSlash(d)))
			if err != nil {
				lines = append(lines, fmt.Sprintf("  %s: %v", d, err))
				continue
			}
			var ino uint64
			if st, ok := fi.Sys().(*syscall.Stat_t); ok {
				ino = st.Ino
			}
			// Full mode, not Mode().Type(): Type() drops the permission bits, so every
			// entry printed as "d---------" and read like a lost-permissions bug.
			lines = append(lines, fmt.Sprintf("  %s: %s ino=%#x size=%d", d, fi.Mode(), ino, fi.Size()))
		}
	}
	sort.Strings(lines)
	return "mount view:\n" + strings.Join(lines, "\n")
}

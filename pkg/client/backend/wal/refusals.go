package wal

import (
	"strings"
	"sync"

	"go.gmountie.dev/gmountie/pkg/proto"
)

// refusals remembers, per path, that the server refused a write the application
// was already told had succeeded. The next fsync, close or rename that asks about
// the path reports it, once, like the kernel does for a failed writeback.
type refusals struct {
	mu     sync.Mutex
	byPath map[string]*refusal
}

type refusal struct {
	st proto.FsError
	// toldAbove: the fsync of a directory above has reported it. The file itself
	// has not.
	toldAbove bool
}

func (r *refusals) add(entries []QuarantinedOp, st proto.FsError) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byPath == nil {
		r.byPath = map[string]*refusal{}
	}
	for _, e := range entries {
		for _, p := range []string{e.Op.Path, e.Op.NewPath} {
			if p != "" {
				r.byPath[p] = &refusal{st: st}
			}
		}
	}
}

// take returns and forgets path's error, FS_OK if there is none.
func (r *refusals) take(path string) proto.FsError {
	r.mu.Lock()
	defer r.mu.Unlock()
	ref := r.byPath[path]
	if ref == nil {
		return proto.FsError_FS_OK
	}
	delete(r.byPath, path)
	return ref.st
}

// takeTree is take for path, or else for something beneath it that no takeTree has
// reported yet.
func (r *refusals) takeTree(path string) proto.FsError {
	if st := r.take(path); st != proto.FsError_FS_OK {
		return st
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	st := proto.FsError_FS_OK
	for p, ref := range r.byPath {
		if !ref.toldAbove && (path == "" || strings.HasPrefix(p, path+"/")) {
			ref.toldAbove = true
			st = ref.st
		}
	}
	return st
}

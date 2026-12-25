package gofuse

import (
	"path"
	"strings"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/hanwen/go-fuse/v3/fs"
	"go.uber.org/zap"
)

// KernelNotifier returns a backend.RemoteChangeListener that invalidates the
// kernel's caches for paths another client changed: the dentry for the name
// (so the next access LOOKUPs again instead of reusing a cached name→inode
// mapping) and, for content changes, the inode's attrs and page cache.
//
// Without it, a dentry cached for entry_timeout survives another client's
// rename/delete: a local open of that name reaches the OLD inode — whose
// server path may by now be a different file — and the operation lands on
// the wrong file (found by the torture harness: a write to "e/c" went to
// "e/f" after a peer renamed e/c away and this client renamed the inode on).
//
// Only inodes the kernel already knows are touched (GetChild never creates
// one), so a change to an unvisited path costs nothing.
func KernelNotifier(root fs.InodeEmbedder) backend.RemoteChangeListener {
	node, _ := root.EmbeddedInode().Operations().(*gMountieNode)
	return func(c backend.RemoteChange) {
		if node != nil && c.File.Ino != 0 {
			for _, n := range node.opened.of(c.File) { // whatever name it was opened by
				if errno := n.NotifyContent(0, 0); errno != 0 {
					log.Log.Debug("kernel content invalidation failed", zap.String("path", c.Path), zap.Error(errno))
				}
			}
		}
		switch c.Kind {
		case backend.RemoteMutated:
			invalidate(root, c.Path, true)
		case backend.RemoteDeleted:
			invalidate(root, c.Path, false)
			forget(root, c.Path)
		case backend.RemoteRenamed:
			invalidate(root, c.Path, false)
			invalidate(root, c.NewPath, false)
			forget(root, c.Path)
			forget(root, c.NewPath) // a rename over it replaced what it named
		}
	}
}

// invalidate drops the kernel dentry for p (in its parent) and, when content
// is set, the attrs + page cache of p's inode.
func invalidate(root fs.InodeEmbedder, p string, content bool) {
	p = strings.Trim(p, "/")
	if p == "" {
		return
	}
	dir, name := path.Split(p)
	parent := walk(root.EmbeddedInode(), strings.Trim(dir, "/"))
	if parent == nil {
		return // the kernel never looked up anything under dir
	}
	if content {
		if child := parent.GetChild(name); child != nil {
			if errno := child.NotifyContent(0, 0); errno != 0 {
				log.Log.Debug("kernel content invalidation failed", zap.String("path", p), zap.Error(errno))
			}
		}
	}
	if errno := parent.NotifyEntry(name); errno != 0 {
		log.Log.Debug("kernel entry invalidation failed", zap.String("path", p), zap.Error(errno))
	}
}

// forget drops the name p from a hard-linked inode once the server says p was
// deleted or renamed over. Invalidating the kernel dentry is not enough for a
// hard-linked file: its one inode lists every name it was seen under, a node
// addresses the server by the first of them (livePath), and a name that
// another client deleted or renamed something over would route this client's
// ops on the file to whatever now holds that name.
//
// Only inodes with more than one name are touched. Events arrive
// asynchronously, so p may already have been looked up again and point at
// the right inode; removing that name from an inode's ONLY name would orphan
// it, while a hard-linked inode keeps its other names (and the next lookup
// adds p back).
func forget(root fs.InodeEmbedder, p string) {
	p = strings.Trim(p, "/")
	if p == "" {
		return
	}
	dir, name := path.Split(p)
	parent := walk(root.EmbeddedInode(), strings.Trim(dir, "/"))
	if parent == nil {
		return
	}
	if child := parent.GetChild(name); child != nil && len(child.Parents()) > 1 {
		parent.RmChild(name)
	}
}

// walk follows rel ("a/b") from in through children the kernel has looked up.
func walk(in *fs.Inode, rel string) *fs.Inode {
	if rel == "" {
		return in
	}
	for _, comp := range strings.Split(rel, "/") {
		if in = in.GetChild(comp); in == nil {
			return nil
		}
	}
	return in
}

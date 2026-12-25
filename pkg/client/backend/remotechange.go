package backend

// RemoteChangeKind classifies a change another client made on the server.
type RemoteChangeKind int

const (
	// RemoteMutated: content or attributes of Path changed (incl. creation).
	RemoteMutated RemoteChangeKind = iota
	// RemoteDeleted: Path was removed.
	RemoteDeleted
	// RemoteRenamed: Path was renamed to NewPath.
	RemoteRenamed
)

// RemoteChange is one change pushed by the server (Subscribe), after the
// client cache has applied it.
type RemoteChange struct {
	Kind    RemoteChangeKind
	Path    string
	NewPath string
	// File is the file that changed (for a rename: the one now at NewPath). Zero
	// if unknown. It may be open, or cached by the kernel, under another name.
	File FileID
}

// RemoteChangeObserver is implemented by layers below the cache that keep state
// about open files. The cache, which receives the changes, tells them before
// the RemoteChangeListener. A layer that implements it forwards the call to the
// layer below.
type RemoteChangeObserver interface {
	ObserveRemoteChange(RemoteChange)
}

// NotifyRemoteChange tells b (if it listens) about c.
func NotifyRemoteChange(b FileSystemBackend, c RemoteChange) {
	if o, ok := b.(RemoteChangeObserver); ok {
		o.ObserveRemoteChange(c)
	}
}

// RemoteChangeListener is notified of remote changes. The FUSE adapter uses it
// to invalidate the KERNEL's dentry/attr/page caches: the client cache alone
// cannot do that, and a kernel dentry cached for entry_timeout can otherwise
// route a local operation to the wrong inode after another client renamed or
// deleted the name. Must not block for long; called on the push goroutine.
type RemoteChangeListener func(RemoteChange)

// RemoteChangeSource is implemented by backends that observe remote changes
// (the cache's Subscribe consumer).
type RemoteChangeSource interface {
	SetRemoteChangeListener(RemoteChangeListener)
}

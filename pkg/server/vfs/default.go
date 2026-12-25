package vfs

import (
	"context"
	"syscall"

	"github.com/hanwen/go-fuse/v3/fuse"
)

// DefaultFileSystem answers every op with ENOSYS (StatFs with nil); RunAs runs
// the op and CheckRoot reports success. For test fakes that implement only
// part of FileSystem — real implementations implement every method, so the
// compiler catches one that is missing.
type DefaultFileSystem struct{}

var _ FileSystem = DefaultFileSystem{}

func (DefaultFileSystem) GetAttr(context.Context, string, *fuse.Caller) (*fuse.Attr, syscall.Errno) {
	return nil, syscall.ENOSYS
}
func (DefaultFileSystem) SetAttr(context.Context, string, *SetAttrIn, *fuse.Caller) (bool, syscall.Errno) {
	return false, syscall.ENOSYS
}
func (DefaultFileSystem) Access(context.Context, string, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) StatFs(context.Context, string) *fuse.StatfsOut { return nil }
func (DefaultFileSystem) Mkdir(context.Context, string, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Symlink(context.Context, string, string, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Find(context.Context, FileID, string, *fuse.Caller) (string, syscall.Errno) {
	return "", syscall.ESTALE
}

func (DefaultFileSystem) Readlink(context.Context, string, *fuse.Caller) (string, syscall.Errno) {
	return "", syscall.ENOSYS
}
func (DefaultFileSystem) Link(context.Context, string, string, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Rename(context.Context, string, string, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Rmdir(context.Context, string, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Unlink(context.Context, string, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) GetXAttr(context.Context, string, string, *fuse.Caller) ([]byte, syscall.Errno) {
	return nil, syscall.ENOSYS
}
func (DefaultFileSystem) ListXAttr(context.Context, string, *fuse.Caller) ([]string, syscall.Errno) {
	return nil, syscall.ENOSYS
}
func (DefaultFileSystem) RemoveXAttr(context.Context, string, string, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) SetXAttr(context.Context, string, string, []byte, int, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Open(context.Context, string, uint32, *fuse.Caller) (File, syscall.Errno) {
	return nil, syscall.ENOSYS
}
func (DefaultFileSystem) Create(context.Context, string, uint32, uint32, *fuse.Caller) (File, syscall.Errno) {
	return nil, syscall.ENOSYS
}
func (DefaultFileSystem) FsyncPath(context.Context, string, bool, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) ReadDir(context.Context, string, ReadDirOptions, *fuse.Caller, func([]DirEntryPlus) error) (syscall.Errno, error) {
	return syscall.ENOSYS, nil
}
func (DefaultFileSystem) RunAs(_ context.Context, op func()) syscall.Errno {
	op()
	return fuse.OK
}
func (DefaultFileSystem) CheckRoot() error { return nil }

// DefaultFile answers every op with ENOSYS (Release does nothing). Embed it
// in test fakes that implement only part of File.
type DefaultFile struct{}

var _ File = DefaultFile{}

func (DefaultFile) Read([]byte, int64) (fuse.ReadResult, syscall.Errno) { return nil, syscall.ENOSYS }
func (DefaultFile) Write([]byte, int64) (uint32, syscall.Errno)         { return 0, syscall.ENOSYS }
func (DefaultFile) GetLk(uint64, *fuse.FileLock, uint32, *fuse.FileLock) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFile) SetLk(uint64, *fuse.FileLock, uint32) syscall.Errno { return syscall.ENOSYS }
func (DefaultFile) SetLkw(context.Context, uint64, *fuse.FileLock, uint32) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFile) Flush() syscall.Errno                          { return syscall.ENOSYS }
func (DefaultFile) Release()                                      {}
func (DefaultFile) Fsync(int) syscall.Errno                       { return syscall.ENOSYS }
func (DefaultFile) GetAttr(*fuse.Attr) syscall.Errno              { return syscall.ENOSYS }
func (DefaultFile) SetAttr(*SetAttrIn) (bool, syscall.Errno)      { return false, syscall.ENOSYS }
func (DefaultFile) Allocate(uint64, uint64, uint32) syscall.Errno { return syscall.ENOSYS }

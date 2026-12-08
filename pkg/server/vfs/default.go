package vfs

import (
	"context"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v3/fuse"
)

// DefaultFileSystem answers every op with ENOSYS (StatFs with nil). Embed it
// to implement only part of FileSystem.
type DefaultFileSystem struct{}

var _ FileSystem = DefaultFileSystem{}

func (DefaultFileSystem) GetAttr(context.Context, string, *fuse.Caller) (*fuse.Attr, syscall.Errno) {
	return nil, syscall.ENOSYS
}
func (DefaultFileSystem) Chmod(context.Context, string, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Chown(context.Context, string, uint32, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Utimens(context.Context, string, *time.Time, *time.Time, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Truncate(context.Context, string, uint64, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Access(context.Context, string, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Link(context.Context, string, string, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Mkdir(context.Context, string, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Mknod(context.Context, string, uint32, uint32, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Rename(context.Context, string, string, *fuse.Caller) syscall.Errno {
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
func (DefaultFileSystem) OpenDir(context.Context, string, *fuse.Caller) ([]fuse.DirEntry, syscall.Errno) {
	return nil, syscall.ENOSYS
}
func (DefaultFileSystem) Symlink(context.Context, string, string, *fuse.Caller) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFileSystem) Readlink(context.Context, string, *fuse.Caller) (string, syscall.Errno) {
	return "", syscall.ENOSYS
}
func (DefaultFileSystem) StatFs(context.Context, string) *fuse.StatfsOut { return nil }

// DefaultFile answers every op with ENOSYS (Release does nothing). Embed it
// to implement only part of File.
type DefaultFile struct{}

var _ File = DefaultFile{}

func (DefaultFile) Read([]byte, int64) (fuse.ReadResult, syscall.Errno) { return nil, syscall.ENOSYS }
func (DefaultFile) Write([]byte, int64) (uint32, syscall.Errno)         { return 0, syscall.ENOSYS }
func (DefaultFile) GetLk(uint64, *fuse.FileLock, uint32, *fuse.FileLock) syscall.Errno {
	return syscall.ENOSYS
}
func (DefaultFile) SetLk(uint64, *fuse.FileLock, uint32) syscall.Errno  { return syscall.ENOSYS }
func (DefaultFile) SetLkw(uint64, *fuse.FileLock, uint32) syscall.Errno { return syscall.ENOSYS }
func (DefaultFile) Flush() syscall.Errno                                { return syscall.ENOSYS }
func (DefaultFile) Release()                                            {}
func (DefaultFile) Fsync(int) syscall.Errno                             { return syscall.ENOSYS }
func (DefaultFile) Truncate(uint64) syscall.Errno                       { return syscall.ENOSYS }
func (DefaultFile) GetAttr(*fuse.Attr) syscall.Errno                    { return syscall.ENOSYS }
func (DefaultFile) Chown(uint32, uint32) syscall.Errno                  { return syscall.ENOSYS }
func (DefaultFile) Chmod(uint32) syscall.Errno                          { return syscall.ENOSYS }
func (DefaultFile) Utimens(*time.Time, *time.Time) syscall.Errno        { return syscall.ENOSYS }
func (DefaultFile) Allocate(uint64, uint64, uint32) syscall.Errno       { return syscall.ENOSYS }

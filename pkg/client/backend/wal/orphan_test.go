package wal

import (
	"syscall"
	"testing"

	"go.gmountie.dev/gmountie/pkg/client/backend"

	"github.com/stretchr/testify/suite"
)

type OrphanSuite struct{ suite.Suite }

func TestOrphanSuite(t *testing.T) { suite.Run(t, new(OrphanSuite)) }

func (s *OrphanSuite) overlayWithFile(path, data string) *Overlay {
	ov := NewOverlay()
	ov.Apply(Op{Kind: OpCreate, Path: path, Mode: syscall.S_IFREG | 0o644})
	ov.Apply(Op{Kind: OpWrite, Path: path, Offset: 0, Data: []byte(data)})
	return ov
}

// TestSnapshotIsIndependent: the orphan copy diverges from the overlay node.
func (s *OrphanSuite) TestSnapshotIsIndependent() {
	ov := s.overlayWithFile("f", "hello")
	o, ok := ov.SnapshotFile("f")
	s.Require().True(ok)
	o.writeAt([]byte("J"), 0)
	ov.Apply(Op{Kind: OpWrite, Path: "f", Offset: 1, Data: []byte("E")})
	buf := make([]byte, 8)
	n := o.readAt(buf, 0)
	s.Equal("Jello", string(buf[:n]), "orphan writes stay private; later overlay writes don't leak in")
	s.Equal(uint64(5), o.getAttr().Size)
}

func (s *OrphanSuite) TestSnapshotRefusesNonOwnedFiles() {
	ov := NewOverlay()
	ov.Apply(Op{Kind: OpWrite, Path: "base-delta", Offset: 0, Data: []byte("x")})
	_, ok := ov.SnapshotFile("base-delta")
	s.False(ok, "a base-delta node doesn't hold the whole file")
	_, ok = ov.SnapshotFile("missing")
	s.False(ok)
	ov.Apply(Op{Kind: OpMkdir, Path: "d", Mode: syscall.S_IFDIR | 0o755})
	_, ok = ov.SnapshotFile("d")
	s.False(ok, "directories are not orphaned")
}

func (s *OrphanSuite) TestOrphanSetAttr() {
	ov := s.overlayWithFile("f", "hello world")
	o, _ := ov.SnapshotFile("f")
	a := o.setAttr(backend.SetAttrIn{Valid: backend.FATTR_SIZE | backend.FATTR_MODE, Size: 5, Mode: 0o600})
	s.Equal(uint64(5), a.Size)
	s.Equal(uint32(syscall.S_IFREG|0o600), a.Mode)
	a = o.setAttr(backend.SetAttrIn{Valid: backend.FATTR_SIZE, Size: 8})
	buf := make([]byte, 16)
	n := o.readAt(buf, 0)
	s.Equal("hello\x00\x00\x00", string(buf[:n]), "extend after shrink reads zeros")
	s.Equal(uint64(8), a.Size)
}

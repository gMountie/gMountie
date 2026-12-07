package wal

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/suite"
)

type SparseBufSuite struct{ suite.Suite }

func TestSparseBufSuite(t *testing.T) { suite.Run(t, new(SparseBufSuite)) }

func (s *SparseBufSuite) read(b *sparseBuf, off, n int64) []byte {
	out := make([]byte, n)
	b.ReadAt(out, off)
	return out
}

func (s *SparseBufSuite) TestWriteReadAcrossChunks() {
	var b sparseBuf
	data := bytes.Repeat([]byte("x"), sparseChunk+10)
	b.WriteAt(data, sparseChunk-5)
	s.Equal(int64(2*sparseChunk+5), b.Len())
	s.Equal(data, s.read(&b, sparseChunk-5, int64(len(data))))
	s.Equal(make([]byte, 5), s.read(&b, sparseChunk-10, 5), "unwritten bytes read as zeros")
}

func (s *SparseBufSuite) TestHugeExtendAllocatesNothing() {
	var b sparseBuf
	b.Truncate(1 << 40)
	s.Equal(int64(1<<40), b.Len())
	s.Empty(b.chunks, "a truncate-extend must not allocate data")
	s.Equal(make([]byte, 8), s.read(&b, 1<<40-8, 8))
	b.WriteAt([]byte("far"), 1<<39)
	s.Len(b.chunks, 1, "one far write allocates one chunk")
	s.Equal([]byte("far"), s.read(&b, 1<<39, 3))
}

func (s *SparseBufSuite) TestShrinkThenExtendZeroesTheTail() {
	var b sparseBuf
	b.WriteAt(bytes.Repeat([]byte("a"), 3*sparseChunk), 0)
	b.Truncate(sparseChunk + 7)
	s.Equal(int64(sparseChunk+7), b.Len())
	s.Len(b.chunks, 2, "chunks wholly past the new size are dropped")
	b.Truncate(3 * sparseChunk)
	s.Equal(bytes.Repeat([]byte("a"), 7), s.read(&b, sparseChunk, 7))
	s.Equal(make([]byte, 10), s.read(&b, sparseChunk+7, 10), "bytes cut by the shrink come back as zeros")
}

func (s *SparseBufSuite) TestReadPastLenIsZeros() {
	var b sparseBuf
	b.WriteAt([]byte("hi"), 0)
	s.Equal([]byte{'h', 'i', 0, 0}, s.read(&b, 0, 4))
}

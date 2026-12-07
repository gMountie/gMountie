package wal

// sparseChunk is the allocation unit of sparseBuf.
const sparseChunk = 64 << 10

// sparseBuf holds a deferred file's pending bytes sparsely: fixed-size chunks
// allocated only where data was written, and a logical length. Unwritten
// ranges (holes, a truncate-extend) cost nothing and read as zeros, so a
// `truncate -s 1T` or a write at a far offset no longer materialises the whole
// file in memory (#276).
type sparseBuf struct {
	chunks map[int64][]byte // chunk index → sparseChunk bytes
	size   int64
}

// Len is the logical length (like len() of the dense slice it replaces).
func (b *sparseBuf) Len() int64 { return b.size }

// WriteAt copies p to offset off, growing Len as needed.
func (b *sparseBuf) WriteAt(p []byte, off int64) {
	if len(p) == 0 {
		return
	}
	if b.chunks == nil {
		b.chunks = make(map[int64][]byte)
	}
	for len(p) > 0 {
		idx, in := off/sparseChunk, off%sparseChunk
		c := b.chunks[idx]
		if c == nil {
			c = make([]byte, sparseChunk)
			b.chunks[idx] = c
		}
		n := copy(c[in:], p)
		p, off = p[n:], off+int64(n)
	}
	b.size = max(b.size, off)
}

// ReadAt fills dst with the bytes at off; anything unwritten or past Len reads
// as zeros.
func (b *sparseBuf) ReadAt(dst []byte, off int64) {
	for len(dst) > 0 {
		idx, in := off/sparseChunk, off%sparseChunk
		n := min(int64(len(dst)), sparseChunk-in)
		if c := b.chunks[idx]; c != nil {
			copy(dst[:n], c[in:in+n])
		} else {
			clear(dst[:n])
		}
		dst, off = dst[n:], off+n
	}
}

// clone returns an independent copy (chunks are copied, holes stay holes).
func (b *sparseBuf) clone() sparseBuf {
	c := sparseBuf{size: b.size}
	if len(b.chunks) > 0 {
		c.chunks = make(map[int64][]byte, len(b.chunks))
		for idx, chunk := range b.chunks {
			c.chunks[idx] = append([]byte(nil), chunk...)
		}
	}
	return c
}

// Truncate sets Len to size. Shrinking drops chunks wholly past it and zeroes
// the cut tail of the last one, so a later extend reads zeros there.
func (b *sparseBuf) Truncate(size int64) {
	if size < b.size {
		for idx := range b.chunks {
			if idx*sparseChunk >= size {
				delete(b.chunks, idx)
			}
		}
		if in := size % sparseChunk; in != 0 {
			if c := b.chunks[size/sparseChunk]; c != nil {
				clear(c[in:])
			}
		}
	}
	b.size = size
}

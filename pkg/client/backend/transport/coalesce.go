package transport

import (
	"sync"

	"github.com/google/uuid"
)

// CoalescedWrite is a contiguous batch of buffered bytes on its way to the
// server. It is immutable: a batch the server did not answer is sent again with
// the same bytes and RequestID, so that one it did execute is not applied twice
// (which would duplicate bytes in an O_APPEND file).
type CoalescedWrite struct {
	Offset    int64
	Data      []byte
	RequestID string
	// Fused: sent as WriteAndFlush, not as a streaming Write. A resend must use
	// the same RPC, since the server caches the reply by RequestID.
	Fused bool
}

// WriteCoalescer accumulates small contiguous writes per fd. Big writes bypass
// it. Bytes leave it in two steps, so that they are never out of sight while
// the server does not have them yet: Take hands out a batch and keeps it, and
// Settle forgets it once its fate is known.
//
// The mutex is held only across in-memory work, never across network I/O.
// Take and Settle are for the holder of walHandle.sendMu; Append is not.
type WriteCoalescer struct {
	mu        sync.Mutex
	threshold int
	buf       []byte
	startOff  int64
	sending   *CoalescedWrite
}

// NewWriteCoalescer returns a WriteCoalescer that is full at threshold bytes.
// threshold must be positive; without coalescing there is no coalescer.
func NewWriteCoalescer(threshold int) *WriteCoalescer {
	return &WriteCoalescer{threshold: threshold}
}

// Append buffers data at offset off. ok is false, and nothing is buffered, when
// data does not continue the buffered bytes or the buffer is already full: the
// caller must send what is buffered first. full reports that the buffer has now
// reached the threshold and should be sent.
func (c *WriteCoalescer) Append(data []byte, off int64) (ok, full bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.buf) >= c.threshold {
		return false, true
	}
	if len(c.buf) == 0 {
		c.startOff = off
	} else if off != c.startOff+int64(len(c.buf)) {
		return false, false
	}
	c.buf = append(c.buf, data...)
	return true, len(c.buf) >= c.threshold
}

// HasPending reports whether any bytes are buffered or not yet settled.
func (c *WriteCoalescer) HasPending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.buf) > 0 || c.sending != nil
}

// Unsent reports whether a batch was handed out and not settled.
func (c *WriteCoalescer) Unsent() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sending != nil
}

// Take returns the batch to send next: the unsettled one if there is one, else
// the buffered bytes, to be sent as fused says. Returns nil if there is neither.
func (c *WriteCoalescer) Take(fused bool) *CoalescedWrite {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sending == nil && len(c.buf) > 0 {
		c.sending = &CoalescedWrite{
			Offset:    c.startOff,
			Data:      append([]byte(nil), c.buf...),
			RequestID: uuid.NewString(),
			Fused:     fused,
		}
		c.buf = c.buf[:0] // keep the capacity for the next batch
	}
	return c.sending
}

// Settle forgets the batch Take handed out: the server has it, or refused it.
func (c *WriteCoalescer) Settle() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sending = nil
}

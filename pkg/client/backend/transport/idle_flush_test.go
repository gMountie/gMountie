package transport

import "time"

// Unit tests leave writes buffered on purpose; a flush firing later would hit
// the mock of a finished test. The idle-flush test shortens this itself.
func init() { idleFlushAfter = time.Hour }

package grpc

import (
	"container/list"
	"context"
	"net"
	"sync"
	"time"

	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/pkg/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

// maxPreLoginBytes is what a connection may send before it has logged in. A
// login takes a few KiB, but after a server restart a pooled connection may start
// with a full write (1 MiB) for a session the server no longer knows.
const maxPreLoginBytes = 2 << 20

// errPreLoginBytes ends a connection that sent too much before its login.
var errPreLoginBytes = errors.New("too much data before the login")

// loginGuard bounds what strangers can make the server hold: gRPC reads whole
// messages (up to max_recv_message_size, on many streams) before an interceptor
// sees them, and accepts any number of connections. Until a connection has
// carried one authenticated request, the guard limits its bytes, and it counts
// towards max. When max is reached the OLDEST such connection is closed, not
// the new one: a real client logs in within moments, so a flood can't lock it
// out by just sitting on the slots.
//
// Connections that logged in are never touched.
type loginGuard struct {
	max     int
	metrics *metrics.Metrics

	mu       sync.Mutex
	waiting  *list.List // of *guardedConn, oldest first
	stopped  bool
	lastWarn time.Time
}

func newLoginGuard(limit int, m *metrics.Metrics) *loginGuard {
	return &loginGuard{max: limit, metrics: m, waiting: list.New()}
}

// wrap returns lis with every accepted connection under the guard.
func (g *loginGuard) wrap(lis net.Listener) net.Listener {
	return &guardedListener{Listener: lis, guard: g}
}

func (g *loginGuard) admit(c net.Conn) *guardedConn {
	gc := &guardedConn{Conn: c, guard: g, budget: maxPreLoginBytes}
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		_ = c.Close()
		return gc
	}
	var evicted *guardedConn
	if g.waiting.Len() >= g.max {
		evicted, _ = g.waiting.Front().Value.(*guardedConn)
		g.removeLocked(evicted)
	}
	gc.slot = g.waiting.PushBack(gc)
	g.mu.Unlock()
	if evicted != nil {
		g.dropped(evicted, "too_many_connections")
		_ = evicted.Conn.Close()
	}
	return gc
}

// stop closes every connection that has not logged in, and any that still
// arrives. gRPC's own Stop waits for unfinished handshakes: one stranger who
// connects and says nothing would hold up a shutdown for two minutes.
func (g *loginGuard) stop() {
	g.mu.Lock()
	g.stopped = true
	var open []*guardedConn
	for g.waiting.Len() > 0 {
		c, _ := g.waiting.Front().Value.(*guardedConn)
		g.removeLocked(c)
		open = append(open, c)
	}
	g.mu.Unlock()
	for _, c := range open {
		_ = c.Conn.Close()
	}
}

// removeLocked ends c's wait; it reports whether c was still waiting.
func (g *loginGuard) removeLocked(c *guardedConn) bool {
	if c.slot == nil {
		return false
	}
	g.waiting.Remove(c.slot)
	c.slot = nil
	return true
}

func (g *loginGuard) release(c *guardedConn) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.removeLocked(c)
}

// dropped counts a closed connection, and logs at most one per interval.
func (g *loginGuard) dropped(c *guardedConn, reason string) {
	if g.metrics != nil {
		g.metrics.PreLoginDropInc(reason)
	}
	g.mu.Lock()
	due := time.Since(g.lastWarn) >= authWarnInterval
	if due {
		g.lastWarn = time.Now()
	}
	g.mu.Unlock()
	if due {
		log.Log.Warn("closed a connection that had not logged in",
			zap.String("reason", reason), zap.String("peer", c.Conn.RemoteAddr().String()))
	}
}

// tap runs when a request's headers arrive, before its body is read. A pooled
// connection's first request can be a large write, so a known session has to
// lift the limits here; waiting for the interceptor would be too late.
func (g *loginGuard) tap(sessions service.SessionManager) tap.ServerInHandle {
	return func(ctx context.Context, info *tap.Info) (context.Context, error) {
		if ids := info.Header.Get(common.MetadataSessionID); sessions != nil && len(ids) > 0 && ids[0] != "" {
			if _, err := sessions.Get(ids[0]); err == nil {
				markLoggedIn(ctx)
			} else if info.FullMethodName != methodSessionCreate && info.FullMethodName != methodSessionResume {
				// What the handler would say, before the body takes up memory. The
				// client logs in again and repeats the request.
				return ctx, status.Error(codes.Aborted, "session not found")
			}
		}
		return ctx, nil
	}
}

// TagRPC implements stats.Handler.
func (g *loginGuard) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

// HandleRPC closes a connection that sends compressed data before its login:
// maxPreLoginBytes counts what arrives, and that can unpack to far more. Our
// client compresses nothing without a session. gRPC names the compression only
// here, after the tap and before it reads the body.
func (g *loginGuard) HandleRPC(_ context.Context, s stats.RPCStats) {
	in, ok := s.(*stats.InHeader)
	if !ok || in.Compression == "" || in.Compression == encoding.Identity {
		return
	}
	if a, ok := in.RemoteAddr.(guardedAddr); ok && g.release(a.conn) {
		g.dropped(a.conn, "compressed")
		_ = a.conn.Conn.Close()
	}
}

// TagConn implements stats.Handler.
func (g *loginGuard) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

// HandleConn implements stats.Handler.
func (g *loginGuard) HandleConn(context.Context, stats.ConnStats) {}

// markLoggedIn lifts the limits from the connection that carries ctx's request.
func markLoggedIn(ctx context.Context) {
	if p, ok := peer.FromContext(ctx); ok {
		if a, ok := p.Addr.(guardedAddr); ok {
			a.conn.guard.release(a.conn)
		}
	}
}

type guardedListener struct {
	net.Listener
	guard *loginGuard
}

func (l *guardedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.guard.admit(c), nil
}

type guardedConn struct {
	net.Conn
	guard *loginGuard
	// slot is the place among the waiting connections, nil once logged in or
	// closed. Guarded by guard.mu.
	slot *list.Element
	// budget is what is left of maxPreLoginBytes. Only Read uses it, and only
	// one goroutine reads a connection at a time.
	budget int
}

func (c *guardedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.budget < 0 {
		return n, err // settled: logged in
	}
	if c.budget -= n; c.budget < 0 && c.guard.release(c) {
		c.guard.dropped(c, "too_much_data")
		_ = c.Conn.Close()
		return 0, errPreLoginBytes
	}
	return n, err
}

func (c *guardedConn) Close() error {
	c.guard.release(c)
	return c.Conn.Close()
}

// RemoteAddr carries the connection along: it is the one thing of a connection
// that a request's context gives back.
func (c *guardedConn) RemoteAddr() net.Addr { return guardedAddr{Addr: c.Conn.RemoteAddr(), conn: c} }

type guardedAddr struct {
	net.Addr
	conn *guardedConn
}

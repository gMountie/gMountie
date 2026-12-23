package grpc

import (
	"context"
	"path"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	commongrpc "go.gmountie.dev/gmountie/pkg/common/grpc"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// UnaryServerMetricsInterceptor records per-RPC duration and error
// counters tagged with volume + op + (on error) the gRPC code. The
// volume is read from the request via the GetVolume getter — requests
// without one (e.g. SessionService.Create) are tagged with volume="".
func UnaryServerMetricsInterceptor(m *metrics.Metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		volume := ""
		if v, ok := req.(commongrpc.VolumeCarrier); ok {
			volume = v.GetVolume()
		}
		// "/gmountie.RpcFs/Mkdir" -> "Mkdir"
		op := path.Base(info.FullMethod)

		resp, err := handler(ctx, req)
		m.RequestDurationObserve(volume, op, time.Since(start).Seconds())
		if err != nil {
			m.RpcErrorInc(volume, op, status.Code(err).String())
		} else {
			fsErrors.observe(m, volume, op, resp)
		}
		return resp, err
	}
}

// StreamServerMetricsInterceptor records per-RPC duration and error counters
// for streaming RPCs (Read/Subscribe/Keepalive) — the hottest data-path
// methods, previously invisible to gmountie_server_request_duration_seconds
// and rpc_errors_total. The volume label is read from the first received
// message carrying a GetVolume getter: for server-streaming methods the
// request passes through RecvMsg before the handler runs. Streams that never receive a
// volume-carrying message (e.g. Keepalive) are tagged volume="".
//
// Duration here is whole-stream wall time (open → finish), not per-frame —
// the per-frame signal lives in gmountie_server_bytes_total.
func StreamServerMetricsInterceptor(m *metrics.Metrics) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		op := path.Base(info.FullMethod)
		ws := &volumePeekStream{ServerStream: ss, m: m, op: op}
		err := handler(srv, ws)
		m.RequestDurationObserve(ws.volume(), op, time.Since(start).Seconds())
		if err != nil {
			m.RpcErrorInc(ws.volume(), op, status.Code(err).String())
		}
		return err
	}
}

// volumePeekStream captures the volume from the first received message that
// carries one. The mutex guards against the (handler goroutine) writer racing
// the (interceptor) reader on handler return.
type volumePeekStream struct {
	grpc.ServerStream
	mu  sync.Mutex
	vol string
	m   *metrics.Metrics
	op  string
}

// SendMsg counts in-band filesystem errors in stream replies (Write's reply,
// Read frames, Apply's ack).
func (s *volumePeekStream) SendMsg(msg any) error {
	if s.m != nil {
		fsErrors.observe(s.m, s.volume(), s.op, msg)
	}
	return s.ServerStream.SendMsg(msg)
}

func (s *volumePeekStream) RecvMsg(msg any) error {
	err := s.ServerStream.RecvMsg(msg)
	if err == nil && s.vol == "" { // unsynchronized read is safe: RecvMsg has a single caller goroutine
		if v, ok := msg.(commongrpc.VolumeCarrier); ok {
			s.mu.Lock()
			if s.vol == "" {
				s.vol = v.GetVolume()
			}
			s.mu.Unlock()
		}
	}
	return err
}

func (s *volumePeekStream) volume() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vol
}

// fsErrors is the process-wide in-band filesystem error reporter.
var fsErrors = newFsErrorReporter(time.Minute)

// fsErrorReporter counts in-band FsErrors (gRPC OK, non-OK status in the
// reply) and logs the operator-actionable ones — the server's own disk is
// full, failing or read-only — at most once per interval per (volume, errno),
// with the count since the last line. ENOENT/EEXIST/EACCES… are ordinary
// application outcomes: counted, never logged.
type fsErrorReporter struct {
	interval time.Duration
	mu       sync.Mutex
	last     map[fsErrKey]time.Time
	pending  map[fsErrKey]int
}

type fsErrKey struct{ volume, errno string }

func newFsErrorReporter(interval time.Duration) *fsErrorReporter {
	return &fsErrorReporter{interval: interval, last: map[fsErrKey]time.Time{}, pending: map[fsErrKey]int{}}
}

// operatorErrnos are the errnos that mean the server's storage needs
// attention.
var operatorErrnos = map[proto.FsError]bool{
	proto.FsError_FS_ENOSPC: true,
	proto.FsError_FS_EIO:    true,
	proto.FsError_FS_EROFS:  true,
	proto.FsError_FS_EDQUOT: true,
	proto.FsError_FS_EMFILE: true,
	proto.FsError_FS_ENFILE: true,
}

// fsStatus extracts the in-band status of a reply, if it carries one.
func fsStatus(msg any) (proto.FsError, bool) {
	switch r := msg.(type) {
	case interface{ GetStatus() proto.FsError }:
		return r.GetStatus(), true
	case interface{ GetFserr() proto.FsError }:
		return r.GetFserr(), true
	}
	return proto.FsError_FS_OK, false
}

func (r *fsErrorReporter) observe(m *metrics.Metrics, volume, op string, msg any) {
	st, ok := fsStatus(msg)
	if !ok || st == proto.FsError_FS_OK {
		return
	}
	errno := strings.TrimPrefix(st.String(), "FS_")
	m.FsErrorInc(volume, op, errno)
	if !operatorErrnos[st] {
		return
	}
	k := fsErrKey{volume, errno}
	r.mu.Lock()
	r.pending[k]++
	now := time.Now()
	if now.Sub(r.last[k]) < r.interval {
		r.mu.Unlock()
		return
	}
	n := r.pending[k]
	r.pending[k] = 0
	r.last[k] = now
	r.mu.Unlock()
	msgText := "filesystem error on a volume's storage — check the server's disk"
	if st == proto.FsError_FS_EMFILE || st == proto.FsError_FS_ENFILE {
		msgText = "a client could not open a file: too many open files — see server.session.max_open_files_per_user, " +
			"max_open_files and the server's own limit (ulimit -n)"
	}
	log.Log.Warn(msgText,
		zap.String("volume", volume), zap.String("errno", errno), zap.String("last_op", op),
		zap.Int("count_since_last_report", n))
}

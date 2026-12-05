package grpc

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/metrics"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vReq struct{}

func (vReq) GetVolume() string { return "photos" }

type MetricsInterceptorTestSuite struct {
	suite.Suite
	m *metrics.Metrics
}

func (s *MetricsInterceptorTestSuite) SetupTest() { s.m = metrics.NewMetrics() }

func (s *MetricsInterceptorTestSuite) TestRecordsDurationAndError() {
	interceptor := UnaryServerMetricsInterceptor(s.m)
	info := &grpc.UnaryServerInfo{FullMethod: "/gmountie.RpcFs/Mkdir"}
	handler := func(ctx context.Context, req any) (any, error) {
		return nil, status.Error(codes.Unavailable, "boom")
	}
	_, err := interceptor(context.Background(), vReq{}, info, handler)
	s.Require().Error(err)
	s.Assert().Equal(1, int(testutil.ToFloat64(s.m.RpcErrors.WithLabelValues("photos", "Mkdir", "Unavailable"))))
	s.Assert().Equal(1, testutil.CollectAndCount(s.m.RequestDuration))
}

func (s *MetricsInterceptorTestSuite) TestNoErrorCounterOnOK() {
	interceptor := UnaryServerMetricsInterceptor(s.m)
	info := &grpc.UnaryServerInfo{FullMethod: "/gmountie.RpcFs/Mkdir"}
	handler := func(ctx context.Context, req any) (any, error) { return struct{}{}, nil }
	_, err := interceptor(context.Background(), vReq{}, info, handler)
	s.Require().NoError(err)
	s.Assert().Equal(0, int(testutil.ToFloat64(s.m.RpcErrors.WithLabelValues("photos", "Mkdir", "OK"))))
	s.Assert().Equal(1, testutil.CollectAndCount(s.m.RequestDuration))
}

func (s *MetricsInterceptorTestSuite) TestMissingVolumeGetter() {
	// Requests without GetVolume (e.g. SessionService) tag volume="".
	interceptor := UnaryServerMetricsInterceptor(s.m)
	info := &grpc.UnaryServerInfo{FullMethod: "/gmountie.SessionService/Create"}
	handler := func(ctx context.Context, req any) (any, error) { return struct{}{}, nil }
	_, err := interceptor(context.Background(), struct{}{}, info, handler)
	s.Require().NoError(err)
	s.Assert().Equal(1, testutil.CollectAndCount(s.m.RequestDuration))
}

// fakeMetricsStream is a minimal grpc.ServerStream delivering one
// volume-carrying message.
type fakeMetricsStream struct {
	grpc.ServerStream
	delivered bool
}

func (f *fakeMetricsStream) Context() context.Context { return context.Background() }

func (f *fakeMetricsStream) RecvMsg(msg any) error {
	if f.delivered {
		return status.Error(codes.Canceled, "done")
	}
	f.delivered = true
	*(msg.(*vMsg)) = vMsg{volume: "photos"}
	return nil
}

type vMsg struct{ volume string }

func (m *vMsg) GetVolume() string { return m.volume }

func (s *MetricsInterceptorTestSuite) TestStreamRecordsDurationWithVolumeFromFirstFrame() {
	interceptor := StreamServerMetricsInterceptor(s.m)
	info := &grpc.StreamServerInfo{FullMethod: "/gmountie.RpcFile/Read"}
	err := interceptor(nil, &fakeMetricsStream{}, info, func(_ any, ss grpc.ServerStream) error {
		var m vMsg
		return ss.RecvMsg(&m) // handler receives the request frame
	})
	s.Require().NoError(err)
	s.Assert().Equal(1, testutil.CollectAndCount(s.m.RequestDuration))
	// The histogram series must carry the volume captured from the first frame.
	c, errC := s.m.RequestDuration.GetMetricWithLabelValues("photos", "Read")
	s.Require().NoError(errC)
	s.Require().NotNil(c)
}

func (s *MetricsInterceptorTestSuite) TestStreamRecordsErrorCode() {
	interceptor := StreamServerMetricsInterceptor(s.m)
	info := &grpc.StreamServerInfo{FullMethod: "/gmountie.RpcFile/Write"}
	err := interceptor(nil, &fakeMetricsStream{}, info, func(_ any, ss grpc.ServerStream) error {
		var m vMsg
		_ = ss.RecvMsg(&m)
		return status.Error(codes.Unavailable, "boom")
	})
	s.Require().Error(err)
	s.Assert().Equal(1, int(testutil.ToFloat64(s.m.RpcErrors.WithLabelValues("photos", "Write", "Unavailable"))))
}

func (s *MetricsInterceptorTestSuite) TestStreamWithoutVolumeTagsEmpty() {
	// Keepalive-style stream: no message carries a volume.
	interceptor := StreamServerMetricsInterceptor(s.m)
	info := &grpc.StreamServerInfo{FullMethod: "/gmountie.SessionService/Keepalive"}
	err := interceptor(nil, &fakeMetricsStream{delivered: true}, info, func(_ any, _ grpc.ServerStream) error {
		return nil
	})
	s.Require().NoError(err)
	c, errC := s.m.RequestDuration.GetMetricWithLabelValues("", "Keepalive")
	s.Require().NoError(errC)
	s.Require().NotNil(c)
}

// TestVolumePeekStreamRace pins the happens-before contract between the
// RecvMsg writer (handler goroutine) and the volume() reader (interceptor
// goroutine). Under -race it catches any future change that moves the
// s.vol write outside the mutex.
func (s *MetricsInterceptorTestSuite) TestVolumePeekStreamRace() {
	inner := &fakeMetricsStream{}
	ws := &volumePeekStream{ServerStream: inner}

	const iterations = 1000

	// Reader goroutine: poll volume() concurrently with RecvMsg writes.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_ = ws.volume()
		}
	}()

	// Writer goroutine (this goroutine): drive RecvMsg, alternating between
	// volume-carrying and non-carrying messages so s.vol is written at least once.
	for i := 0; i < iterations; i++ {
		if i%2 == 0 {
			var m vMsg
			_ = ws.RecvMsg(&m)
		} else {
			// Reset delivered so the next even iteration delivers again.
			inner.delivered = false
		}
	}

	wg.Wait()
	// After at least one volume-carrying RecvMsg, volume() must return "photos".
	s.Assert().Equal("photos", ws.volume())
}

func TestMetricsInterceptorTestSuite(t *testing.T) {
	suite.Run(t, new(MetricsInterceptorTestSuite))
}

// sinkStream accepts SendMsg (the base fake has no sender).
type sinkStream struct{ fakeMetricsStream }

func (*sinkStream) SendMsg(any) error { return nil }

// TestInBandFsErrorIsCounted: a filesystem error travels in-band (gRPC OK,
// non-OK FsError in the reply); it used to be invisible to every metric.
func (s *MetricsInterceptorTestSuite) TestInBandFsErrorIsCounted() {
	interceptor := UnaryServerMetricsInterceptor(s.m)
	info := &grpc.UnaryServerInfo{FullMethod: "/gmountie.RpcFs/Mkdir"}
	handler := func(ctx context.Context, req any) (any, error) {
		return &proto.MkdirReply{Status: proto.FsError_FS_ENOSPC}, nil
	}
	_, err := interceptor(context.Background(), vReq{}, info, handler)
	s.Require().NoError(err)
	s.Equal(1, int(testutil.ToFloat64(s.m.FsErrors.WithLabelValues("photos", "Mkdir", "ENOSPC"))))
	s.Equal(0, int(testutil.ToFloat64(s.m.RpcErrors.WithLabelValues("photos", "Mkdir", "OK"))))

	ok := func(ctx context.Context, req any) (any, error) { return &proto.MkdirReply{}, nil }
	_, err = interceptor(context.Background(), vReq{}, info, ok)
	s.Require().NoError(err)
	s.Equal(1, testutil.CollectAndCount(s.m.FsErrors), "an OK reply adds no series")
}

// TestStreamInBandFsErrorIsCounted: the same for a stream's reply (Write's
// reply, Apply's ack).
func (s *MetricsInterceptorTestSuite) TestStreamInBandFsErrorIsCounted() {
	interceptor := StreamServerMetricsInterceptor(s.m)
	info := &grpc.StreamServerInfo{FullMethod: "/gmountie.RpcFs/Apply"}
	err := interceptor(nil, &sinkStream{}, info, func(_ any, ss grpc.ServerStream) error {
		var m vMsg
		_ = ss.RecvMsg(&m)
		return ss.SendMsg(&proto.ApplyAck{Fserr: proto.FsError_FS_EIO})
	})
	s.Require().NoError(err)
	s.Equal(1, int(testutil.ToFloat64(s.m.FsErrors.WithLabelValues("photos", "Apply", "EIO"))))
}

// TestFsErrorReporterRateLimitsWarnings: operator errnos log once per
// interval per (volume, errno); ordinary errnos never log.
func (s *MetricsInterceptorTestSuite) TestFsErrorReporterRateLimitsWarnings() {
	r := newFsErrorReporter(time.Hour)
	for range 5 {
		r.observe(s.m, "photos", "Write", &proto.WriteReply{Status: proto.FsError_FS_ENOSPC})
	}
	r.observe(s.m, "photos", "Lookup", &proto.MkdirReply{Status: proto.FsError_FS_ENOENT})
	r.mu.Lock()
	defer r.mu.Unlock()
	s.Len(r.last, 1, "ENOENT is an application outcome: never logged")
	s.Equal(4, r.pending[fsErrKey{"photos", "ENOSPC"}], "later ENOSPCs are batched into the next report")
	s.Equal(5, int(testutil.ToFloat64(s.m.FsErrors.WithLabelValues("photos", "Write", "ENOSPC"))))
}

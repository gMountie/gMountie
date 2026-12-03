package controller

import (
	"path"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/proto"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/hanwen/go-fuse/v2/fuse/pathfs"
	"golang.org/x/sys/unix"
)

// Subscribe is the server-streaming RPC for cache-invalidation push.
// One stream per (client connection, volume); the controller subscribes
// to the local EventBus, filters each event by the principal's per-path
// access, and forwards survivors to the stream until ctx cancels or send
// fails. The per-path filter closes the spec §11 metadata-leak gap: a
// subscriber must not learn the existence of paths it cannot stat.
func (r *RpcServerImpl) Subscribe(request *proto.SubscribeRequest, stream proto.RpcFs_SubscribeServer) error {
	// Bind the principal ONCE for the lifetime of the stream. The handler
	// is a long-lived goroutine without per-op ctx; identity-refresh-on-
	// resume is deferred (spec §11). BindIdentity also validates the volume.
	ctx := stream.Context()
	boundFS, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return err
	}
	if r.metrics != nil {
		r.metrics.SubscribeSubscribersInc(request.Volume)
		defer r.metrics.SubscribeSubscribersDec(request.Volume)
	}
	// Bind the subscriber to its client session so the bus can skip echoing the
	// client its own mutations (Event.OriginSession). The session-id rides in
	// the stream's metadata (sessionIDStreamInterceptor stamps it on Subscribe);
	// an empty value (no metadata) simply disables the skip for this stream.
	events, busDone, cancel := r.bus.Subscribe(request.Volume, sessionIDFromContext(ctx))
	defer cancel()
	// Immediate heartbeat: the subscription is registered, so every mutation
	// from here on will be delivered. Telling the client now (instead of at
	// the next periodic tick, up to subscribe_heartbeat_interval later) starts
	// its live trust epoch right away, so entries it caches after mount don't
	// each need a revalidation once the first periodic heartbeat arrives.
	if err := stream.Send(&proto.SubscribeEvent{Kind: proto.SubscribeEvent_HEARTBEAT}); err != nil {
		return err
	}
	fctx := createContext(ctx, request.Caller)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-busDone:
			// Subscription ended on the bus side (bus Close or a backpressure
			// overflow drop). The event channel is never closed — done is the
			// termination signal (SS-M1).
			return nil
		case ev := <-events:
			if !accessibleToPrincipal(boundFS, ev, fctx) {
				continue
			}
			if err := stream.Send(toPBEvent(ev)); err != nil {
				return err
			}
		}
	}
}

// accessibleToPrincipal reports whether the bound principal can see the
// event's path(s). Heartbeats carry no path and always pass. Rename
// requires access to BOTH sides — otherwise we'd leak that a rename
// happened between two paths the subscriber can't see, or expose a
// partially-visible rename whose semantics they couldn't reconstruct.
//
// A path that still exists is checked with F_OK (existence): the kernel
// checks search (X) on every component, which matches "could this
// principal have observed this path through a normal stat". A path that
// is already GONE when the event is filtered — a delete, or the old side
// of a rename — can no longer be resolved (ENOENT), so it is checked as
// "could the principal look up names in its parent directory" (X_OK on
// the parent). Checking the vanished leaf itself dropped every delete and
// rename event, so peers never got push-invalidated for unlink/rmdir/
// rename and served the removed entries until their TTL expired.
func accessibleToPrincipal(boundFS pathfs.FileSystem, ev serverio.Event, fctx *fuse.Context) bool {
	switch ev.Kind {
	case serverio.KindHeartbeat:
		return true
	case serverio.KindDeleted:
		return canLookupIn(boundFS, parentDir(ev.Path), fctx)
	case serverio.KindRenamed:
		if !canLookupIn(boundFS, parentDir(ev.Path), fctx) {
			return false
		}
		if ev.NewPath != "" && !boundFS.Access(ev.NewPath, syscall.F_OK, fctx).Ok() {
			return false
		}
		return true
	default:
		return boundFS.Access(ev.Path, syscall.F_OK, fctx).Ok()
	}
}

// canLookupIn reports whether the principal may resolve names inside dir.
func canLookupIn(boundFS pathfs.FileSystem, dir string, fctx *fuse.Context) bool {
	return boundFS.Access(dir, unix.X_OK, fctx).Ok()
}

// parentDir returns the volume-relative parent of p ("" for a top-level
// entry, i.e. the volume root), matching the path convention events use.
func parentDir(p string) string {
	d := path.Dir(p)
	if d == "." {
		return ""
	}
	return d
}

func toPBEvent(ev serverio.Event) *proto.SubscribeEvent {
	pb := &proto.SubscribeEvent{
		Path:       ev.Path,
		NewPath:    ev.NewPath,
		NewVersion: ev.NewVersion,
	}
	switch ev.Kind {
	case serverio.KindMutated:
		pb.Kind = proto.SubscribeEvent_MUTATED
	case serverio.KindDeleted:
		pb.Kind = proto.SubscribeEvent_DELETED
	case serverio.KindRenamed:
		pb.Kind = proto.SubscribeEvent_RENAMED
	case serverio.KindHeartbeat:
		pb.Kind = proto.SubscribeEvent_HEARTBEAT
	default:
		pb.Kind = proto.SubscribeEvent_KIND_UNSPECIFIED
	}
	return pb
}

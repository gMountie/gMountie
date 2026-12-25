package cache

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// subscribeBackendOps is the subset of cachedBackend the consumer
// needs. Pulled into an interface so the consumer is unit-testable
// without spinning up a full cachedBackend.
type subscribeBackendOps interface {
	invalidateAttr(path string)
	invalidateData(path string)
	invalidateDir(path string)
	invalidateXAttr(path string)
	invalidateSubtree(path string)
	// notifyRemote tells the open handles, the layers below and the registered
	// listener (the FUSE adapter's kernel-cache invalidation) about an applied
	// change.
	notifyRemote(change backend.RemoteChange)
}

// subscribeStream is the subset of proto.RpcFs_SubscribeClient the
// consumer needs. Lets tests inject a fake.
type subscribeStream interface {
	Recv() (*proto.SubscribeEvent, error)
}

// subscribeConsumer runs one goroutine per cachedBackend that owns
// the Subscribe stream, drains events into cache invalidations, and
// flips the validityTracker. On stream error it sleeps with
// exponential backoff (1s → 30s) and reconnects.
type subscribeConsumer struct {
	client          invalidationSource
	volume          string
	cache           subscribeBackendOps
	validity        *validityTracker
	open            func(ctx context.Context) (subscribeStream, error)
	unverifiedSince time.Time // zero when currently verified
	rec             metrics.Recorder
	after           func(time.Duration) <-chan time.Time // time.After, or a test's
}

// Waits between attempts to open the push stream.
const (
	minSubscribeBackoff = time.Second
	maxSubscribeBackoff = 30 * time.Second
)

func newSubscribeConsumer(client invalidationSource, volume string, cache subscribeBackendOps, validity *validityTracker, rec metrics.Recorder) *subscribeConsumer {
	c := &subscribeConsumer{client: client, volume: volume, cache: cache, validity: validity, rec: rec, after: time.After}
	// Capture the mounter's local identity once: Subscribe is a long-lived
	// background loop with no per-op FUSE ctx (matches the WhoAmI pattern in
	// pkg/client/grpc/client.go). The server uses this Caller to bind a
	// per-principal identity and filter events by per-path access.
	caller := &proto.Caller{Owner: &proto.Owner{
		Uid: uint32(os.Getuid()),
		Gid: uint32(os.Getgid()),
	}}
	c.open = func(ctx context.Context) (subscribeStream, error) {
		return client.Subscribe(ctx, &proto.SubscribeRequest{Volume: volume, Caller: caller}, grpc.WaitForReady(true))
	}
	return c
}

func (c *subscribeConsumer) run(ctx context.Context) {
	// Consumer starts unverified; signal metrics.
	c.unverifiedSince = time.Now()
	c.rec.SubscribeStreamStateSet(false)

	backoff := minSubscribeBackoff
	for ctx.Err() == nil {
		err := c.runOnce(ctx)
		if c.validity.globalState() == stateVerified {
			backoff = minSubscribeBackoff // the stream worked: this is a new outage
		}
		if err != nil && ctx.Err() == nil {
			log.Log.Warn("subscribe stream error",
				zap.String("volume", c.volume),
				zap.Error(err),
			)
		}
		// Stream is down: mark unverified and record the transition time.
		c.validity.markGlobalUnverified()
		c.rec.SubscribeStreamStateSet(false)
		if c.unverifiedSince.IsZero() {
			c.unverifiedSince = time.Now()
		}
		select {
		case <-ctx.Done():
			return
		case <-c.after(backoff):
		}
		backoff = min(2*backoff, maxSubscribeBackoff)
	}
}

func (c *subscribeConsumer) runOnce(ctx context.Context) error {
	stream, err := c.open(ctx)
	if err != nil {
		return err
	}
	sawHeartbeat := false
	for {
		ev, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		c.handle(ev)
		if !sawHeartbeat && ev.Kind == proto.SubscribeEvent_HEARTBEAT {
			c.validity.markGlobalVerified()
			sawHeartbeat = true
			// Record time spent unverified before this first heartbeat.
			if !c.unverifiedSince.IsZero() {
				c.rec.CacheUnverifiedAdd(time.Since(c.unverifiedSince).Seconds())
				c.unverifiedSince = time.Time{}
			}
			c.rec.SubscribeStreamStateSet(true)
		}
	}
}

// invalidatePathAndParent drops the cached attrs, data, and parent directory
// listing for p. Any operation that modifies the directory tree — create,
// unlink, rename — bumps the parent's mtime on the server. Over-invalidating
// the parent attr on plain writes is cheap (one extra Stat RTT at most) and
// safe, so we apply the same pattern uniformly across all event kinds.
func (c *subscribeConsumer) invalidatePathAndParent(p string) {
	parent := backend.ParentPath(p)
	c.cache.invalidateAttr(p)
	c.cache.invalidateData(p)
	c.cache.invalidateXAttr(p)
	c.cache.invalidateDir(parent)
	c.cache.invalidateAttr(parent)
}

func (c *subscribeConsumer) handle(ev *proto.SubscribeEvent) {
	file := backend.FileID{Ino: ev.Ino, Gen: ev.Generation}
	switch ev.Kind {
	case proto.SubscribeEvent_MUTATED:
		c.rec.SubscribeEventReceivedInc("mutated")
		c.invalidatePathAndParent(ev.Path)
		c.cache.notifyRemote(backend.RemoteChange{Kind: backend.RemoteMutated, Path: ev.Path, File: file})
	case proto.SubscribeEvent_DELETED:
		c.rec.SubscribeEventReceivedInc("deleted")
		c.invalidatePathAndParent(ev.Path)
		// The deleted path may be a directory whose descendants are cached (a
		// server-side recursive delete). Drop the whole subtree so a stale
		// descendant can't resurface if the path is recreated (issue #159).
		c.cache.invalidateSubtree(ev.Path)
		// Invalidate only — never record "does not exist" here. Events carry
		// no order relative to this client's own operations: a peer's delete
		// can arrive after this client recreated the path (its own create is
		// never echoed back), and a negative entry then hid the newer file
		// for the negative TTL. The next lookup asks the server instead.
		c.cache.notifyRemote(backend.RemoteChange{Kind: backend.RemoteDeleted, Path: ev.Path, File: file})
	case proto.SubscribeEvent_RENAMED:
		c.rec.SubscribeEventReceivedInc("renamed")
		for _, p := range []string{ev.Path, ev.NewPath} {
			c.invalidatePathAndParent(p)
			c.cache.invalidateSubtree(p) // a renamed directory moves its whole subtree (issue #159)
		}
		// No negative entry for the old name, for the same reason as DELETED.
		c.cache.notifyRemote(backend.RemoteChange{Kind: backend.RemoteRenamed, Path: ev.Path, NewPath: ev.NewPath, File: file})
	case proto.SubscribeEvent_HEARTBEAT:
		c.rec.SubscribeEventReceivedInc("heartbeat")
		// verified-state flip is handled by runOnce after the first heartbeat
	}
}

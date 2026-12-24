package commands

import (
	"context"
	"sync"
	"time"

	"go.gmountie.dev/gmountie/pkg/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// serverWatchInterval is how often a mount asks its server again what
// `gmountie status` shows about it. A var so tests can shorten it.
var serverWatchInterval = 30 * time.Second

// watchedClient is what serverWatch needs of a client.
type watchedClient interface {
	Version() proto.VersionServiceClient
	WhoAmI(ctx context.Context, volume string) (*proto.Identity, error)
	SessionLive() bool
	SessionProblem() error
	MetaTimeout() time.Duration
}

// serverWatch keeps what can change on the server while a volume is mounted and
// its session goes on: the release, after an upgrade, and the access to the volume.
type serverWatch struct {
	client watchedClient
	volume string

	mu       sync.Mutex
	version  string
	noAccess bool
}

// start asks the server from time to time until stop is called.
func (w *serverWatch) start() (stop func()) {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(serverWatchInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if w.client.SessionLive() {
					w.ask()
				}
			}
		}
	}()
	return func() { close(done) }
}

// ask keeps the last answer when the server gives none.
func (w *serverWatch) ask() {
	ctx, cancel := context.WithTimeout(context.Background(), w.client.MetaTimeout())
	defer cancel()
	version, versionErr := w.client.Version().Get(ctx, &proto.VersionRequest{})
	_, accessErr := w.client.WhoAmI(ctx, w.volume)
	w.mu.Lock()
	defer w.mu.Unlock()
	if versionErr == nil {
		w.version = version.GetVersion()
	}
	switch status.Code(accessErr) {
	case codes.OK:
		w.noAccess = false
	case codes.PermissionDenied, codes.NotFound:
		w.noAccess = true
	}
}

// refresh writes the present state of the session and the last answers to st.
func (w *serverWatch) refresh(st *mountState) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st.ServerVersion = w.version
	st.Healthy, st.Problem = w.client.SessionLive(), sessionProblem(w.client.SessionProblem())
	if st.Healthy && w.noAccess {
		st.Healthy, st.Problem = false, "no access to the volume any more"
	}
}

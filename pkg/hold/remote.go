package hold

import (
	"context"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/converged-computing/fluxq/pkg/hold/holdv1"
)

// Remote is a Hold served by another program over gRPC. It is always given
// the offers: what the program needs is not known here.
type Remote struct {
	Target string
	// Timeout bounds one decision (default 5s). A scheduling pass waits for
	// it, and when it runs out every job stays held.
	Timeout time.Duration
	conn    *grpc.ClientConn
	client  holdv1.HoldClient
}

// Dial reaches a Hold at target (host:port). creds nil means no transport
// security, which is for a Hold on the same host or a network you trust.
func Dial(target string, creds credentials.TransportCredentials) (*Remote, error) {
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, err
	}
	return &Remote{Target: target, conn: conn, client: holdv1.NewHoldClient(conn)}, nil
}

func (r *Remote) Name() string    { return "grpc:" + r.Target }
func (*Remote) NeedsOffers() bool { return true }
func (r *Remote) Close() error    { return r.conn.Close() }

func (r *Remote) Decide(ctx context.Context, req *holdv1.DecideRequest) (*holdv1.DecideResponse, error) {
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return r.client.Decide(ctx, req)
}

type server struct {
	holdv1.UnimplementedHoldServer
	h Hold
}

func (s server) Decide(ctx context.Context, req *holdv1.DecideRequest) (*holdv1.DecideResponse, error) {
	return s.h.Decide(ctx, req)
}

// Serve answers for h on lis until the server is stopped. It returns the
// server so the caller can stop it.
func Serve(lis net.Listener, h Hold, opts ...grpc.ServerOption) *grpc.Server {
	s := grpc.NewServer(opts...)
	holdv1.RegisterHoldServer(s, server{h: h})
	go func() { _ = s.Serve(lis) }()
	return s
}

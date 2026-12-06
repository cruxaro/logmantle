// Package streamclient connects to the authenticated public stream service.
package streamclient

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type Client struct {
	wire.StreamClient
	conn *grpc.ClientConn
}

func Dial(target, cluster string, id uint64, files config.TLSFiles) (*Client, error) {
	addr, err := netip.ParseAddrPort(target)
	if err != nil || addr.Port() == 0 || addr.Addr().IsUnspecified() || !config.ValidClusterID(cluster) || id < 1 || id > 3 {
		return nil, errors.New("client requires an IP endpoint, cluster ID and intended voter ID")
	}
	material, err := secure.Load(files)
	if err != nil {
		return nil, err
	}
	actor, ok := secure.StreamPrincipal(material.Certificate.Leaf, cluster)
	if !ok || !consensus.ValidPrincipal(actor) {
		return nil, errors.New("invalid stream client certificate identity")
	}
	if err := material.VerifyLocal("", x509.ExtKeyUsageClientAuth); err != nil {
		return nil, err
	}
	creds := credentials.NewTLS(material.Client(secure.StreamServerName(cluster, id)))
	conn, err := grpc.NewClient("passthrough:///"+target, grpc.WithTransportCredentials(creds),
		grpc.WithDisableServiceConfig(), grpc.WithDisableRetry(),
		grpc.WithConnectParams(grpc.ConnectParams{MinConnectTimeout: time.Second}),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(consensus.MaxStreamPayload+256), grpc.MaxCallRecvMsgSize(consensus.MaxFetchBytes)))
	if err != nil {
		return nil, err
	}
	return &Client{StreamClient: wire.NewStreamClient(conn), conn: conn}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

// Outcome keeps explicit server classifications and treats an unclassified
// failed mutation RPC as ambiguous when admission cannot be excluded.
func Outcome(err error, mutation bool) error {
	if err == nil {
		return nil
	}
	s, _ := status.FromError(err)
	for _, d := range s.Details() {
		if detail, ok := d.(*wire.FailureDetail); ok {
			if detail.LeaderId != 0 {
				return fmt.Errorf("%s, leader voter %d: %w", detail.Classification, detail.LeaderId, err)
			}
			return fmt.Errorf("%s: %w", detail.Classification, err)
		}
	}
	if mutation && s.Code() != codes.PermissionDenied && s.Code() != codes.Unauthenticated {
		return fmt.Errorf("unknown_mutation: %w", err)
	}
	return err
}

func Deadline(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc, error) {
	if timeout < time.Millisecond || timeout > 5*time.Second {
		return nil, nil, errors.New("timeout must be between 1ms and 5s")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	return ctx, cancel, nil
}

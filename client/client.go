// Package client connects to one Logmantle voter using mutual TLS.
//
// Operations require a context deadline. The caller chooses the voter and
// resolves ambiguous mutations. No method follows a hint or resubmits a call.
package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/protobuf/proto"
)

const (
	MaxPayloadBytes = consensus.MaxStreamPayload
	MaxFetchRecords = consensus.MaxFetchRecords
	MaxFetchBytes   = consensus.MaxFetchBytes
	MaxTimeout      = 5 * time.Second
)

// Config identifies one voter and a client principal in the stream trust domain.
// Address must be a literal IP:port. KeyFile must be readable only by its owner.
type Config struct {
	Address   string
	ClusterID string
	VoterID   uint64
	CAFile    string
	CertFile  string
	KeyFile   string
}

// Client is safe for concurrent calls. Serialize appends for the same producer
// to preserve its single-sequence retry window.
type Client struct {
	conn *streamclient.Client
}

// New verifies the local credentials and constructs a reusable connection.
// The first RPC establishes TLS and verifies the intended voter.
func New(cfg Config) (*Client, error) {
	conn, err := streamclient.Dial(cfg.Address, cfg.ClusterID, cfg.VoterID, config.TLSFiles{
		CA: cfg.CAFile, Cert: cfg.CertFile, Key: cfg.KeyFile,
	})
	if err != nil {
		return nil, fmt.Errorf("logmantle: configure client: %w", err)
	}
	return &Client{conn: conn}, nil
}

// Close releases the connection. Closing during a mutation can leave its outcome unknown.
func (c *Client) Close() error { return c.conn.Close() }

// Receipt identifies a committed event. Duplicate means the same latest
// producer sequence and payload previously received this offset.
type Receipt struct {
	Offset    uint64
	Duplicate bool
}

// Event holds a one-based stream offset and caller-owned bytes.
type Event struct {
	Offset  uint64
	Payload []byte
}

// FetchOptions bounds the number of records and total encoded response bytes.
// Zeros select the server defaults of 64 records and 256 KiB.
type FetchOptions struct {
	MaxRecords uint32
	MaxBytes   uint32
}

// Page describes a contiguous prefix starting at the requested offset.
// HighWater is the last event offset at the read barrier.
type Page struct {
	Events     []Event
	HighWater  uint64
	NextOffset uint64
}

func invalid(message string) error {
	return &Error{Kind: InvalidRequest, cause: errors.New(message)}
}

func bounded(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if _, ok := ctx.Deadline(); !ok {
		return nil, nil, invalid("context deadline required")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, &Error{Kind: NotSent, cause: err}
	}
	return streamclient.Deadline(ctx, MaxTimeout)
}

// Append proposes one event. Sequences start at one. After UnknownMutation,
// retain the original principal, producer, sequence and payload for resolution.
// Do not modify payload until the call returns.
func (c *Client) Append(ctx context.Context, producer string, sequence uint64, payload []byte) (Receipt, error) {
	if !config.ValidClusterID(producer) || sequence == 0 || len(payload) > MaxPayloadBytes {
		return Receipt{}, invalid("invalid producer, sequence or payload size")
	}
	call, cancel, err := bounded(ctx)
	if err != nil {
		return Receipt{}, err
	}
	defer cancel()
	reply, err := c.conn.Append(call, &wire.AppendRequest{Producer: producer, Sequence: sequence, Payload: payload})
	if err != nil {
		return Receipt{}, classify(err, true)
	}
	if reply.Offset == 0 {
		return Receipt{}, &Error{Kind: UnknownMutation, cause: errors.New("invalid append receipt")}
	}
	return Receipt{Offset: reply.Offset, Duplicate: reply.Duplicate}, nil
}

// Fetch reads a bounded page with a quorum barrier. An empty page indicates
// the current tail. Pass NextOffset to the next call.
func (c *Client) Fetch(ctx context.Context, offset uint64, opts FetchOptions) (Page, error) {
	if offset == 0 || opts.MaxRecords > MaxFetchRecords || opts.MaxBytes > MaxFetchBytes ||
		(opts.MaxBytes > 0 && opts.MaxBytes < 32) {
		return Page{}, invalid("invalid offset or page bounds")
	}
	call, cancel, err := bounded(ctx)
	if err != nil {
		return Page{}, err
	}
	defer cancel()
	reply, err := c.conn.Fetch(call, &wire.FetchRequest{Offset: offset, MaxRecords: opts.MaxRecords, MaxBytes: opts.MaxBytes})
	if err != nil {
		return Page{}, classify(err, false)
	}
	return decodePage(offset, opts, reply)
}

func decodePage(offset uint64, opts FetchOptions, reply *wire.FetchReply) (Page, error) {
	// Never let a malformed cursor cause a caller to checkpoint skipped events.
	invalidPage := &Error{Kind: InvalidResponse, cause: errors.New("invalid fetch page")}
	count := len(reply.Events)
	if count > MaxFetchRecords || (opts.MaxRecords != 0 && count > int(opts.MaxRecords)) ||
		(opts.MaxBytes != 0 && proto.Size(reply) > int(opts.MaxBytes)) ||
		reply.NextOffset < offset || reply.NextOffset-offset != uint64(count) ||
		reply.NextOffset-1 > reply.HighWater || (count == 0 && offset-1 != reply.HighWater) {
		return Page{}, invalidPage
	}
	page := Page{HighWater: reply.HighWater, NextOffset: reply.NextOffset, Events: make([]Event, count)}
	for i, event := range reply.Events {
		if event == nil || event.Offset != offset+uint64(i) {
			return Page{}, invalidPage
		}
		page.Events[i] = Event{Offset: event.Offset, Payload: event.Payload}
	}
	return page, nil
}

// ReadCheckpoint returns the last committed offset for this principal and
// group, or zero if no progress has been recorded.
func (c *Client) ReadCheckpoint(ctx context.Context, group string) (uint64, error) {
	if !config.ValidClusterID(group) {
		return 0, invalid("invalid checkpoint group")
	}
	call, cancel, err := bounded(ctx)
	if err != nil {
		return 0, err
	}
	defer cancel()
	reply, err := c.conn.ReadCheckpoint(call, &wire.ReadCheckpointRequest{Group: group})
	if err != nil {
		return 0, classify(err, false)
	}
	return reply.Offset, nil
}

// CommitCheckpoint records the last processed offset. Repeating the same
// offset is allowed. A checkpoint cannot atomically commit external effects.
func (c *Client) CommitCheckpoint(ctx context.Context, group string, offset uint64) error {
	if !config.ValidClusterID(group) {
		return invalid("invalid checkpoint group")
	}
	call, cancel, err := bounded(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	reply, err := c.conn.CommitCheckpoint(call, &wire.CommitCheckpointRequest{Group: group, Offset: offset})
	if err != nil {
		return classify(err, true)
	}
	if reply.Offset != offset {
		return &Error{Kind: UnknownMutation, cause: errors.New("invalid checkpoint receipt")}
	}
	return nil
}

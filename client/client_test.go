package client

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMutationFailureBoundary(t *testing.T) {
	for _, tt := range []struct {
		name   string
		code   codes.Code
		detail string
		hint   uint64
		want   Kind
		leader uint64
	}{
		{"deadline", codes.DeadlineExceeded, "", 0, UnknownMutation, 0},
		{"cancel", codes.Canceled, "", 0, UnknownMutation, 0},
		{"lost response", codes.Unavailable, "", 0, UnknownMutation, 0},
		{"server uncertainty", codes.Unavailable, "unknown_mutation", 0, UnknownMutation, 0},
		{"new server disposition", codes.Aborted, "future_type", 0, UnknownMutation, 0},
		{"mismatched classification", codes.Unavailable, "not_leader", 2, UnknownMutation, 0},
		{"bounded hint", codes.FailedPrecondition, "not_leader", 77, NotLeader, 0},
		{"verified hint", codes.FailedPrecondition, "not_leader", 2, NotLeader, 2},
		{"authentication", codes.Unauthenticated, "", 0, Authentication, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			st := status.New(tt.code, "fixture")
			if tt.detail != "" {
				var err error
				st, err = st.WithDetails(&wire.FailureDetail{Classification: tt.detail, LeaderId: tt.hint})
				if err != nil {
					t.Fatal(err)
				}
			}
			err := classify(st.Err(), true)
			if err.Kind != tt.want || err.LeaderID != tt.leader || status.Code(err) != tt.code {
				t.Fatalf("classification = %v", err)
			}
			if tt.code == codes.DeadlineExceeded && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("lost deadline cause")
			}
		})
	}
	if err := classify(status.Error(codes.Unavailable, "read failed"), false); err.Kind == UnknownMutation {
		t.Fatal("read reported an ambiguous mutation")
	}
}

func TestPreflightAndDeadline(t *testing.T) {
	var c Client // A request reaching the transport will fail this test.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := c.Append(t.Context(), "valid", 1, nil)
	if !hasKind(err, InvalidRequest) {
		t.Fatalf("unbounded call: %v", err)
	}
	ctx, done := context.WithTimeout(ctx, time.Second)
	defer done()
	if _, err := c.Append(ctx, "valid", 1, nil); !hasKind(err, NotSent) || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled before send: %v", err)
	}
	if _, err := c.Append(ctx, "invalid id", 1, nil); !hasKind(err, InvalidRequest) {
		t.Fatal(err)
	}
	if _, err := c.Append(ctx, "valid", 0, nil); !hasKind(err, InvalidRequest) {
		t.Fatal(err)
	}
	if _, err := c.Append(ctx, "valid", 1, make([]byte, MaxPayloadBytes+1)); !hasKind(err, InvalidRequest) {
		t.Fatal(err)
	}
	if _, err := c.Fetch(ctx, 1, FetchOptions{MaxBytes: 31}); !hasKind(err, InvalidRequest) {
		t.Fatal(err)
	}
	parent, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	start := time.Now()
	call, stopCall, err := bounded(parent)
	if err != nil {
		t.Fatal(err)
	}
	defer stopCall()
	d, ok := call.Deadline()
	if !ok || d.After(time.Now().Add(MaxTimeout)) || d.Before(start.Add(MaxTimeout-time.Millisecond)) {
		t.Fatal("long deadline was not capped")
	}
}

func hasKind(err error, kind Kind) bool {
	var op *Error
	return errors.As(err, &op) && op.Kind == kind
}

func TestPageRejectsSkippedOffsets(t *testing.T) {
	for _, r := range []*wire.FetchReply{
		{NextOffset: 1, HighWater: 2},
		{NextOffset: 3, HighWater: 2, Events: []*wire.Event{{Offset: 1}}},
		{NextOffset: 2, HighWater: 2, Events: []*wire.Event{{Offset: 2}}},
		{NextOffset: 2, HighWater: 0, Events: []*wire.Event{{Offset: 1}}},
	} {
		if _, err := decodePage(1, FetchOptions{}, r); !hasKind(err, InvalidResponse) {
			t.Fatalf("accepted %v", r)
		}
	}
}

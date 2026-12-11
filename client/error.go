package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Kind is a stable classification for use with errors.As and *Error.
type Kind string

const (
	NotSent            Kind = "not_sent"
	InvalidRequest     Kind = "invalid_request"
	InvalidResponse    Kind = "invalid_response"
	Authentication     Kind = "authentication"
	NotLeader          Kind = "not_leader"
	ResourceExhausted  Kind = "resource_exhausted"
	QuorumUnavailable  Kind = "quorum_unavailable"
	SequenceRejected   Kind = "sequence_rejected"
	RetryConflict      Kind = "retry_conflict"
	CheckpointRejected Kind = "checkpoint_rejected"
	OffsetOutOfRange   Kind = "offset_out_of_range"
	Unavailable        Kind = "unavailable"
	UnknownMutation    Kind = "unknown_mutation"
)

// Error reports one failed operation. LeaderID is a potentially stale hint
// for NotLeader, or zero when unknown. UnknownMutation means the operation
// may have committed even though the caller received no valid receipt.
type Error struct {
	Kind     Kind
	LeaderID uint64
	cause    error
}

func (e *Error) Error() string {
	if e.LeaderID != 0 {
		return fmt.Sprintf("logmantle: %s (leader hint %d): %v", e.Kind, e.LeaderID, e.cause)
	}
	return fmt.Sprintf("logmantle: %s: %v", e.Kind, e.cause)
}

// Unwrap retains the transport or local validation error.
func (e *Error) Unwrap() error { return e.cause }

func classify(err error, mutation bool) *Error {
	s := status.Convert(err)
	result := &Error{Kind: Unavailable, cause: err}
	if mutation {
		// Only a recognized rejection rules out a committed mutation. A new
		// server classification or missing details must fail conservatively.
		result.Kind = UnknownMutation
	}
	switch s.Code() {
	case codes.Unauthenticated, codes.PermissionDenied:
		result.Kind = Authentication
		return result
	case codes.DeadlineExceeded:
		result.cause = errors.Join(err, context.DeadlineExceeded)
	case codes.Canceled:
		result.cause = errors.Join(err, context.Canceled)
	}
	details := s.Details()
	if len(details) != 1 {
		return result
	}
	d, ok := details[0].(*wire.FailureDetail)
	if !ok {
		return result
	}
	kind := Kind(d.Classification)
	// Check the detail and status together. Unknown versions and malformed
	// detail combinations cannot safely establish mutation rejection.
	want := codes.Unknown
	switch kind {
	case NotLeader, SequenceRejected, CheckpointRejected:
		want = codes.FailedPrecondition
	case InvalidRequest:
		want = codes.InvalidArgument
	case ResourceExhausted:
		want = codes.ResourceExhausted
	case RetryConflict:
		want = codes.AlreadyExists
	case OffsetOutOfRange:
		want = codes.OutOfRange
	case QuorumUnavailable:
		want = codes.Unavailable
	default:
		return result
	}
	if s.Code() != want {
		return result
	}
	if kind == NotLeader && d.LeaderId >= 1 && d.LeaderId <= 3 {
		result.LeaderID = d.LeaderId
	}
	result.Kind = kind
	return result
}

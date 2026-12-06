package consensus

import (
	"errors"
	"fmt"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

const MaxEventBytes = limits.PayloadBytes - 24

type appendCommand struct {
	node, request uint64
	payload       string
}

// The on-disk protocol uses the canonical field order in command.proto.
// Parsing fixed fields directly bounds work and rejects malformed commands.
func (a appendCommand) encode() []byte {
	buf := make([]byte, 0, len(a.payload)+24)
	buf = protowire.AppendTag(buf, 1, protowire.VarintType)
	buf = protowire.AppendVarint(buf, a.node)
	buf = protowire.AppendTag(buf, 2, protowire.VarintType)
	buf = protowire.AppendVarint(buf, a.request)
	buf = protowire.AppendTag(buf, 3, protowire.BytesType)
	return protowire.AppendString(buf, a.payload)
}

func decodeAppend(buf []byte) (appendCommand, error) {
	var a appendCommand
	if len(buf) == 0 || len(buf) > limits.PayloadBytes || buf[0] != 8 {
		return a, errors.New("invalid append command node field")
	}
	node, n := protowire.ConsumeVarint(buf[1:])
	if n < 0 || !voter(node) || n != protowire.SizeVarint(node) || len(buf) <= n+1 || buf[n+1] != 16 {
		return a, errors.New("invalid append command request field")
	}
	buf = buf[n+2:]
	request, n := protowire.ConsumeVarint(buf)
	if n < 0 || request == 0 || n != protowire.SizeVarint(request) || len(buf) <= n || buf[n] != 26 {
		return a, errors.New("invalid append command payload field")
	}
	buf = buf[n+1:]
	payload, n := protowire.ConsumeBytes(buf)
	if n < 0 || n != len(buf) || len(payload) > MaxEventBytes || n != protowire.SizeBytes(len(payload)) {
		return a, errors.New("invalid append command payload")
	}
	return appendCommand{node: node, request: request, payload: string(payload)}, nil
}

// EventPayload decodes the user event carried by a Raft entry, if any.
func EventPayload(e raftpb.Entry) (string, bool, error) {
	if e.Type != raftpb.EntryNormal || len(e.Data) == 0 {
		return "", false, nil
	}
	command, err := decodeAppend(e.Data)
	return command.payload, err == nil, err
}

func validateEntry(e raftpb.Entry, clusterID string) error {
	if e.Index <= 3 {
		_, err := bootstrapChange(e, clusterID)
		return err
	}
	if e.Type != raftpb.EntryNormal {
		return fmt.Errorf("unsupported membership entry at index %d", e.Index)
	}
	if len(e.Data) > 0 {
		_, err := decodeAppend(e.Data)
		return err
	}
	return nil
}

func bootstrapChange(e raftpb.Entry, clusterID string) (raftpb.ConfChange, error) {
	var change raftpb.ConfChange
	if e.Index == 0 || e.Index > 3 || e.Term != 1 || e.Type != raftpb.EntryConfChange {
		return change, fmt.Errorf("invalid bootstrap entry at index %d", e.Index)
	}
	if err := change.Unmarshal(e.Data); err != nil {
		return change, fmt.Errorf("decode bootstrap at index %d: %w", e.Index, err)
	}
	if change.Type != raftpb.ConfChangeAddNode || change.NodeID != e.Index || change.ID != 0 || string(change.Context) != clusterID {
		return change, fmt.Errorf("invalid static membership at index %d", e.Index)
	}
	return change, nil
}

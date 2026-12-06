package peer

import (
	"bytes"
	"errors"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

// Check the outer protobuf before the Raft decoder can allocate entries or
// recurse through internal message fields such as Responses or Snapshot.
func decodeMessage(data []byte, out *raftpb.Message) error {
	if len(data) > limits.MessageBytes {
		return errors.New("Raft message exceeds frame size limit")
	}
	raw := data
	var fields uint16
	entries := 0
	for len(data) != 0 {
		field, kind, n := protowire.ConsumeTag(data)
		if n < 0 || field > 13 || field == 9 {
			return errors.New("unsupported Raft protobuf field")
		}
		data = data[n:]
		if field == 7 || field == 12 {
			if kind != protowire.BytesType {
				return errors.New("invalid Raft protobuf field type")
			}
			var value []byte
			value, n = protowire.ConsumeBytes(data)
			if n < 0 || (field == 12 && len(value) > 16) || (field == 7 && len(value) > limits.PayloadBytes+32) {
				return errors.New("invalid message field length")
			}
			if field == 7 {
				entries++
				if entries > limits.Entries {
					return errors.New("too many Raft entries")
				}
			}
		} else {
			if kind != protowire.VarintType {
				return errors.New("invalid Raft protobuf field type")
			}
			var value uint64
			value, n = protowire.ConsumeVarint(data)
			if field == 13 && value != 0 {
				return errors.New("unexpected internal vote field")
			}
		}
		if n < 0 || (field != 7 && fields&(1<<field) != 0) {
			return errors.New("invalid or duplicate Raft protobuf field")
		}
		fields |= 1 << field
		data = data[n:]
	}
	if err := out.Unmarshal(raw); err != nil {
		return err
	}
	canonical, err := out.Marshal()
	if err != nil {
		return err
	}
	if !bytes.Equal(canonical, raw) {
		return errors.New("noncanonical Raft protobuf frame")
	}
	return nil
}

package peer

import (
	"bytes"
	"testing"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestPeerFramePreflightRejectsMalformedPackets(t *testing.T) {
	packet := raftpb.Message{From: 1, To: 2, Term: 2, Type: raftpb.MsgHeartbeat}
	canonical, err := packet.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{
		make([]byte, limits.MessageBytes+1),
		{0xff},
		{0},
		protowire.AppendBytes(protowire.AppendTag(nil, 14, protowire.BytesType), canonical),
		protowire.AppendBytes(protowire.AppendTag(nil, 9, protowire.BytesType), canonical),
		protowire.AppendVarint(protowire.AppendTag(bytes.Clone(canonical), 3, protowire.VarintType), 1),
	} {
		var msg raftpb.Message
		if err := decodeMessage(data, &msg); err == nil {
			t.Fatal("accepted malformed or oversized peer frame")
		}
	}
}

func FuzzPeerFraming(f *testing.F) {
	packet := raftpb.Message{From: 1, To: 2, Term: 2, Type: raftpb.MsgApp, Entries: []raftpb.Entry{{Index: 1, Term: 2, Data: []byte("record")}}}
	canonical, err := packet.Marshal()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(canonical)
	f.Add([]byte{0xff})
	f.Add(protowire.AppendBytes(protowire.AppendTag(nil, 14, protowire.BytesType), canonical))
	f.Fuzz(func(t *testing.T, data []byte) {
		var msg raftpb.Message
		if err := decodeMessage(data, &msg); err == nil {
			encoded, err := msg.Marshal()
			if err != nil || !bytes.Equal(encoded, data) || len(data) > limits.MessageBytes {
				t.Fatal("peer decoder accepted a noncanonical frame")
			}
		}
	})
}

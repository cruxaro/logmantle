package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"go.etcd.io/raft/v3/raftpb"
	"testing"
)

func testImage(t testing.TB) []byte {
	t.Helper()
	b, err := EncodeImage("abc", []raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func TestImageRejectMalformedFrames(t *testing.T) {
	original := testImage(t)
	for i := 0; i < len(original); i++ {
		if _, _, err := DecodeImage(original[:i]); err == nil {
			t.Fatal("accepted truncated image", i)
		}
	}
	for _, name := range []string{"identity", "count", "frame", "trailing", "checksum"} {
		t.Run(name, func(t *testing.T) {
			data := append([]byte(nil), original...)
			body := data[:len(data)-sha256.Size]
			switch name {
			case "identity":
				body[5] = '/'
			case "count":
				binary.BigEndian.PutUint32(body[8:], 0xffffffff)
			case "frame":
				body[15] ^= 32
			case "trailing":
				body = append(body, 0)
			case "checksum":
				data[len(data)-1] ^= 4
			}
			if name != "checksum" {
				digest := sha256.Sum256(body)
				data = append(body, digest[:]...)
			}
			if _, _, err := DecodeImage(data); err == nil {
				t.Fatal("accepted damage")
			}
		})
	}
}
func FuzzDecodeImage(f *testing.F) {
	f.Add(testImage(f))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _ = DecodeImage(data)
		// Recompute the envelope digest to exercise length and framing checks.
		if len(data) < sha256.Size || len(data) > 100000 {
			return
		}
		data = append([]byte(nil), data...)
		d := sha256.Sum256(data[:len(data)-sha256.Size])
		copy(data[len(data)-sha256.Size:], d[:])
		_, _, _ = DecodeImage(data)
	})
}

package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

// A snapshot has no filenames, compression, or nested allocations. The header
// contains a version, an ASCII cluster ID and the committed record count.
// Reusing disk frames preserves the length guard and CRC of every record.
const imageMagic = "LMS1"
const MaxImageBytes = len(imageMagic) + 1 + 64 + 4 + limits.StorageBytes + sha256.Size

func EncodeImage(cluster string, entries []raftpb.Entry) ([]byte, error) {
	if !config.ValidClusterID(cluster) || len(entries) < 3 || len(entries) >= limits.Entries {
		return nil, errors.New("invalid snapshot identity or entry count, allow space for election")
	}
	data := make([]byte, 0, 1024)
	data = append(data, imageMagic...)
	data = append(data, byte(len(cluster)))
	data = append(data, cluster...)
	data = binary.BigEndian.AppendUint32(data, uint32(len(entries)))
	start := len(data)
	for _, e := range entries {
		if len(e.Data) > limits.PayloadBytes || len(data)-start+recordHeader+len(e.Data) > limits.StorageBytes-recordHeader {
			return nil, ErrLimit
		}
		data = append(data, encodeRecord(e)...)
	}
	digest := sha256.Sum256(data)
	return append(data, digest[:]...), nil
}

func DecodeImage(data []byte) (string, []raftpb.Entry, error) {
	if len(data) > MaxImageBytes || len(data) < 5+1+4+sha256.Size || string(data[:4]) != imageMagic {
		return "", nil, errors.New("invalid snapshot size or version")
	}
	body := data[:len(data)-sha256.Size]
	if sha256.Sum256(body) != [sha256.Size]byte(data[len(body):]) {
		return "", nil, errors.New("snapshot checksum mismatch")
	}
	end := 5 + int(body[4])
	if end+4 > len(body) || !config.ValidClusterID(string(body[5:end])) {
		return "", nil, errors.New("invalid snapshot identity")
	}
	count := binary.BigEndian.Uint32(body[end:])
	frames := body[end+4:]
	if count < 3 || count >= limits.Entries || len(frames) < int(count)*recordHeader || len(frames) > limits.StorageBytes-recordHeader {
		return "", nil, ErrLimit
	}
	entries := make([]raftpb.Entry, int(count))
	for i := range entries {
		e, n, err := decodeRecord(frames)
		if err != nil {
			return "", nil, fmt.Errorf("snapshot frame %d: %w", i+1, err)
		}
		entries[i] = e
		frames = frames[n:]
	}
	if len(frames) != 0 {
		return "", nil, errors.New("snapshot has trailing frames")
	}
	return string(body[5:end]), entries, nil
}

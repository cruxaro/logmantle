package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	recordHeader  = 32
	formatVersion = 1
)

var (
	recordMagic = []byte{'L', 'M', 'R', '1', 0, formatVersion}
	castagnoli  = crc32.MakeTable(crc32.Castagnoli)
	order       = binary.BigEndian
	ErrCorrupt  = errors.New("corrupt storage")
	ErrLimit    = errors.New("storage limit exceeded")
)

func validType(t raftpb.EntryType) bool {
	return t == raftpb.EntryNormal || t == raftpb.EntryConfChange || t == raftpb.EntryConfChangeV2
}

func encodeRecord(e raftpb.Entry) []byte {
	record := make([]byte, recordHeader+len(e.Data))
	copy(record, recordMagic)
	order.PutUint16(record[6:], uint16(e.Type))
	order.PutUint32(record[8:], uint32(len(e.Data)))
	order.PutUint64(record[16:], e.Index)
	order.PutUint64(record[24:], e.Term)
	copy(record[recordHeader:], e.Data)
	order.PutUint32(record[12:], recordChecksum(record))
	return record
}

func recordChecksum(record []byte) uint32 {
	crc := crc32.Update(0, castagnoli, record[:12])
	return crc32.Update(crc, castagnoli, record[16:])
}

// decodeRecord returns the first frame. Data aliases the caller's frame buffer.
func decodeRecord(data []byte) (raftpb.Entry, int, error) {
	var e raftpb.Entry
	prefix := min(len(data), len(recordMagic))
	if !bytes.Equal(data[:prefix], recordMagic[:prefix]) {
		return e, 0, fmt.Errorf("%w: record magic or version", ErrCorrupt)
	}
	if len(data) < recordHeader {
		return e, 0, io.ErrUnexpectedEOF
	}
	e.Type = raftpb.EntryType(order.Uint16(data[6:]))
	length := order.Uint32(data[8:])
	e.Index = order.Uint64(data[16:])
	e.Term = order.Uint64(data[24:])
	if length > limits.PayloadBytes || !validType(e.Type) || e.Index == 0 || e.Term == 0 {
		return e, 0, fmt.Errorf("%w: invalid record length, type, index or term", ErrCorrupt)
	}
	size := recordHeader + int(length)
	if len(data) < size {
		return e, 0, io.ErrUnexpectedEOF
	}
	if recordChecksum(data[:size]) != order.Uint32(data[12:]) {
		return e, 0, fmt.Errorf("%w: checksum at index %d", ErrCorrupt, e.Index)
	}
	e.Data = data[recordHeader:size]
	return e, size, nil
}

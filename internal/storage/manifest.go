package storage

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	manifestName     = "manifest.lm"
	stageName        = "manifest.tmp"
	manifestHeader   = 120
	segmentRefBytes  = 32
	maxManifestBytes = manifestHeader + segmentRefBytes*limits.Segments + 4
)

var manifestMagic = []byte{'L', 'M', 'M', '1', 0, formatVersion}

type segment struct {
	first, last uint64
	generation  uint64
	size        int
}

func (s segment) name() string {
	return fmt.Sprintf("seg-%020d-%020d.lm", s.generation, s.first)
}

type manifest struct {
	identity     config.Config
	generation   uint64
	segmentBytes int
	hard         raftpb.HardState
	segments     []segment
}

func (m manifest) last() uint64 {
	if len(m.segments) == 0 {
		return 0
	}
	return m.segments[len(m.segments)-1].last
}

func (m manifest) encode() []byte {
	buf := make([]byte, manifestHeader+segmentRefBytes*len(m.segments)+4)
	copy(buf, manifestMagic)
	order.PutUint16(buf[6:], uint16(len(m.identity.ClusterID)))
	order.PutUint64(buf[8:], m.generation)
	order.PutUint64(buf[16:], m.identity.NodeID)
	order.PutUint32(buf[24:], uint32(m.segmentBytes))
	order.PutUint32(buf[28:], uint32(len(m.segments)))
	order.PutUint64(buf[32:], m.hard.Term)
	order.PutUint64(buf[40:], m.hard.Vote)
	order.PutUint64(buf[48:], m.hard.Commit)
	copy(buf[56:manifestHeader], m.identity.ClusterID)
	for i, s := range m.segments {
		p := buf[manifestHeader+i*segmentRefBytes:]
		order.PutUint64(p, s.first)
		order.PutUint64(p[8:], s.last)
		order.PutUint64(p[16:], s.generation)
		order.PutUint64(p[24:], uint64(s.size))
	}
	order.PutUint32(buf[len(buf)-4:], crc32.Checksum(buf[:len(buf)-4], castagnoli))
	return buf
}

func decodeManifest(buf []byte) (manifest, error) {
	var m manifest
	if len(buf) < manifestHeader+4 || !bytes.Equal(buf[:6], manifestMagic) {
		return m, fmt.Errorf("%w: manifest magic, version or length", ErrCorrupt)
	}
	n := int(order.Uint32(buf[28:]))
	if n > limits.Segments || len(buf) != manifestHeader+segmentRefBytes*n+4 ||
		crc32.Checksum(buf[:len(buf)-4], castagnoli) != order.Uint32(buf[len(buf)-4:]) {
		return m, fmt.Errorf("%w: manifest bounds or checksum", ErrCorrupt)
	}
	idLen := int(order.Uint16(buf[6:]))
	if idLen > 64 {
		return m, fmt.Errorf("%w: cluster ID length", ErrCorrupt)
	}
	m.identity = config.Config{ClusterID: string(buf[56 : 56+idLen]), NodeID: order.Uint64(buf[16:])}
	m.generation = order.Uint64(buf[8:])
	m.segmentBytes = int(order.Uint32(buf[24:]))
	m.hard = raftpb.HardState{Term: order.Uint64(buf[32:]), Vote: order.Uint64(buf[40:]), Commit: order.Uint64(buf[48:])}
	if err := m.identity.Validate(); err != nil {
		return m, fmt.Errorf("%w: manifest identity: %v", ErrCorrupt, err)
	}
	if m.generation == 0 || m.generation == math.MaxUint64 || m.segmentBytes < recordHeader ||
		m.segmentBytes > limits.SegmentBytes || m.hard.Vote > 3 ||
		(m.hard.Term == 0 && (m.hard.Vote != 0 || m.hard.Commit != 0)) {
		return m, fmt.Errorf("%w: invalid manifest state", ErrCorrupt)
	}
	m.segments = make([]segment, n)
	next := uint64(1)
	total := uint64(0)
	for i := range m.segments {
		p := buf[manifestHeader+i*segmentRefBytes:]
		size := order.Uint64(p[24:])
		s := segment{first: order.Uint64(p), last: order.Uint64(p[8:]), generation: order.Uint64(p[16:]), size: int(size)}
		if s.first != next || s.last < s.first || s.last > limits.Entries ||
			s.generation == 0 || s.generation > m.generation ||
			size < recordHeader*(s.last-s.first+1) || size > uint64(m.segmentBytes) {
			return m, fmt.Errorf("%w: invalid segment reference %d", ErrCorrupt, i)
		}
		total += size
		next = s.last + 1
		m.segments[i] = s
	}
	if total > limits.StorageBytes || m.hard.Commit > m.last() {
		return m, fmt.Errorf("%w: storage size or commit boundary", ErrCorrupt)
	}
	return m, nil
}

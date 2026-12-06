// Package limits defines the resource ceilings shared by storage, Raft and simulation.
package limits

const (
	ConfigBytes  = 16 << 10
	PayloadBytes = 64 << 10
	SegmentBytes = 1 << 20
	StorageBytes = 32 << 20
	Entries      = 32_768
	Segments     = 512
	Operations   = 128
	MessageBytes = 256 << 10
	Messages     = 1_024
	SimSteps     = 20_000
)

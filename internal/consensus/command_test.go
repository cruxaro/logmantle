package consensus

import (
	"bytes"
	"math"
	"strings"
	"testing"
)

func TestAppendCommandBoundary(t *testing.T) {
	want := appendCommand{node: 3, request: math.MaxUint64, payload: strings.Repeat("\x00", MaxEventBytes)}
	encoded := want.encode()
	got, err := decodeAppend(encoded)
	if err != nil || got != want {
		t.Fatalf("boundary command did not round trip: length %d, error %v", len(encoded), err)
	}
	for _, malformed := range [][]byte{
		{8, 0, 16, 1, 26, 0},
		{8, 1, 16, 0, 26, 0},
		{8, 0x81, 0, 16, 1, 26, 0},
		{8, 1, 16, 1, 26, 0, 32, 1},
		{8, 1, 16, 1, 26, 1},
		encoded[:len(encoded)-1],
	} {
		if _, err := decodeAppend(malformed); err == nil {
			t.Errorf("accepted malformed append command of length %d", len(malformed))
		}
	}
}

func FuzzDecodeAppend(f *testing.F) {
	f.Add(appendCommand{node: 1, request: 7, payload: "entry"}.encode())
	f.Add(appendCommand{node: 2, request: 8}.encode())
	f.Add([]byte{8, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		cmd, err := decodeAppend(data)
		if err == nil && !bytes.Equal(cmd.encode(), data) {
			t.Fatal("decoded command did not round trip")
		}
	})
}

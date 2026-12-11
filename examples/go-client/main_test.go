package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/orivstelq/logmantle/internal/testkit"
)

type stoppedSink struct{}

func (stoppedSink) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestConsumerRecoversAfterOutputFailure(t *testing.T) {
	const cluster = "digest-example"
	cfg, tls, _ := testkit.StreamConfigs(t, cluster)
	var hosts [4]*nodehost.Host
	for voter := uint64(1); voter <= 3; voter++ {
		if err := nodehost.Initialize(cfg[voter]); err != nil {
			t.Fatal(err)
		}
		h, err := nodehost.Start(t.Context(), cfg[voter])
		if err != nil {
			t.Fatal(err)
		}
		hosts[voter] = h
		t.Cleanup(func() {
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	deadline := time.Now().Add(8 * time.Second)
	var leader uint64
	for time.Now().Before(deadline) && leader == 0 {
		for _, h := range hosts {
			if h != nil {
				s := h.Status()
				if s.IsLeader && s.Applied > 3 {
					leader = s.ID
					break
				}
			}
		}
		if leader == 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if leader == 0 {
		t.Fatal("no elected leader")
	}
	args := []string{"-cluster", cluster, "-target", cfg[leader].Runtime.ClientListen, "-node", strconv.FormatUint(leader, 10), "-ca", tls.CA, "-cert", tls.Cert, "-key", tls.Key, "-sequence", "1"}
	payload := []byte{0, 128, 255, 10}
	if err := run(args, bytes.NewReader(payload), stoppedSink{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("failed sink: %v", err)
	}
	var output bytes.Buffer
	if err := run(args, bytes.NewReader(payload), &output); err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("1 %x\n", sha256.Sum256(payload)); output.String() != want {
		t.Fatalf("recovered output: %q", output.String())
	}
	output.Reset()
	if err := run(args, bytes.NewReader(payload), &output); err != nil || output.Len() != 0 {
		t.Fatalf("completed rerun: %v, %q", err, output.String())
	}
}

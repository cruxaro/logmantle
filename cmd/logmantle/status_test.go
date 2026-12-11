package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/testkit"
)

func TestNodeStatusDoesNotEchoUntrustedListener(t *testing.T) {
	configs, _, _ := testkit.StreamConfigs(t, "operator-test")
	for _, data := range []string{
		"\x1b[2Junexpected response",
		`{"ID":2,"Term":1,"Last":3,"Commit":3,"Applied":3,"StorageBytes":180,"StorageSegments":1}`,
		`{"ID":1,"Term":1,"Last":3,"Commit":3,"Applied":4,"StorageBytes":180,"StorageSegments":1}`,
		`{"ID":1}{}`,
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(data))
		}))
		configs[1].Runtime.OperatorListen = server.Listener.Addr().String()
		cmd := command()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetArgs([]string{"node", "status", "--file", writeNodeConfig(t, configs[1])})
		err := cmd.ExecuteContext(t.Context())
		server.Close()
		if err == nil || out.Len() != 0 {
			t.Fatal("accepted or echoed an invalid status response")
		}
	}
}

func TestNodeStatusFollowerProgress(t *testing.T) {
	configs, _, _ := testkit.StreamConfigs(t, "operator-progress")
	for _, tc := range []struct {
		name      string
		isLeader  bool
		followers string
		accept    bool
		emit      bool
	}{
		{"legacy-leader", true, "", true, false},
		{"legacy-follower", false, "", true, false},
		{"zero-progress", true, "[{},{}]", true, false},
		{"zero-follower-progress", false, "[{},{}]", true, false},
		{"leader-progress", true, `[{"ID":1,"Match":3,"Lag":2},{"ID":3,"Match":5}]`, true, true},
		{"invalid-on-follower", false, `[{"ID":1,"Match":3,"Lag":2},{"ID":3,"Match":5}]`, false, false},
		{"leader-listed", true, `[{"ID":2,"Match":3,"Lag":2},{"ID":3,"Match":5}]`, false, false},
		{"duplicate-voter", true, `[{"ID":1,"Match":3,"Lag":2},{"ID":1,"Match":5}]`, false, false},
		{"impossible-match", true, `[{"ID":1,"Match":6},{"ID":3,"Match":5}]`, false, false},
		{"mismatched-lag", true, `[{"ID":1,"Match":3,"Lag":1},{"ID":3,"Match":5}]`, false, false},
		{"missing-voter", true, `[{"ID":1,"Match":3,"Lag":2}]`, false, false},
		{"extra-voter", true, `[{"ID":1,"Match":3,"Lag":2},{"ID":3,"Match":5},{}]`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leader := 1
			if tc.isLeader {
				leader = 2
			}
			data := fmt.Sprintf(`{"ID":2,"Term":1,"Leader":%d,"IsLeader":%t,"Last":5,"Commit":3,"Applied":3,"StorageBytes":180,"StorageSegments":1`, leader, tc.isLeader)
			if tc.followers != "" {
				data += `,"Followers":` + tc.followers
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, data+"}")
			}))
			defer server.Close()
			configs[2].Runtime.OperatorListen = server.Listener.Addr().String()
			cmd := command()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetArgs([]string{"node", "status", "--file", writeNodeConfig(t, configs[2])})
			err := cmd.ExecuteContext(t.Context())
			if (err == nil) != tc.accept {
				t.Fatalf("unexpected status error: %v", err)
			}
			if !tc.accept && out.Len() != 0 {
				t.Fatalf("rejected status emitted output %q", &out)
			}
			if tc.accept {
				var status consensus.Status
				if err := json.Unmarshal(out.Bytes(), &status); err != nil || status.ID != 2 {
					t.Fatalf("invalid status output: %v, %q", err, &out)
				}
				if got := bytes.Contains(out.Bytes(), []byte(`"Followers"`)); got != tc.emit {
					t.Fatalf("unexpected follower output: %s", &out)
				}
				if tc.emit && status.Followers != ([2]consensus.FollowerProgress{{ID: 1, Match: 3, Lag: 2}, {ID: 3, Match: 5}}) {
					t.Fatalf("incorrect progress: %+v", status.Followers)
				}
			}
		})
	}
}

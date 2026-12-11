package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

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

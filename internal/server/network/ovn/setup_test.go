package ovn

import (
	"encoding/json"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	"github.com/stretchr/testify/require"

	ovnICNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-ic-nb"
	ovnICSB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-ic-sb"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	ovnSB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-sb"
)

// TestSetupFailureClosesConnection checks that a failed constructor closes its connection.
func TestSetupFailureClosesConnection(t *testing.T) {
	check := func(name string, schema func() ovsdb.DatabaseSchema, open func(string) error) {
		for _, step := range []string{"Echo", "Monitor"} {
			stage := strings.ToLower(step)
			t.Run(name+"/"+step, func(t *testing.T) {
				t.Parallel()

				listener, err := net.Listen("tcp", "127.0.0.1:0")
				require.NoError(t, err)
				t.Cleanup(func() { _ = listener.Close() })

				done := make(chan error, 1)
				go func() {
					done <- serveSetupFailure(listener, schema(), stage)
				}()

				err = open("tcp:" + listener.Addr().String())
				require.ErrorContains(t, err, "injected "+stage+" failure")

				require.ErrorIs(t, <-done, io.EOF, "The failed client kept its connection open")
			})
		}
	}

	check("NB", ovnNB.Schema, func(addr string) error {
		_, err := NewNB(addr, "", "", "")
		return err
	})

	check("SB", ovnSB.Schema, func(addr string) error {
		_, err := NewSB(addr, "", "", "")
		return err
	})

	check("ICNB", ovnICNB.Schema, func(addr string) error {
		_, err := NewICNB(addr, "", "", "")
		return err
	})

	check("ICSB", ovnICSB.Schema, func(addr string) error {
		_, err := NewICSB(addr, "", "", "")
		return err
	})
}

// serveSetupFailure keeps the connection open after the injected error to observe the client's EOF.
func serveSetupFailure(listener net.Listener, schema ovsdb.DatabaseSchema, stage string) error {
	conn, err := listener.Accept()
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	err = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if err != nil {
		return err
	}

	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)
	for {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}

		err = decoder.Decode(&req)
		if err != nil {
			return err
		}

		reply := map[string]any{"id": req.ID, "result": nil, "error": nil}
		switch {
		case req.Method == "list_dbs":
			reply["result"] = []string{schema.Name}
		case req.Method == "get_schema":
			reply["result"] = schema
		case req.Method == "echo" && stage == "echo":
			reply["error"] = "injected echo failure"
		case req.Method == "echo":
			reply["result"] = req.Params
		case strings.HasPrefix(req.Method, "monitor"):
			reply["error"] = "injected monitor failure"
		default:
			reply["error"] = "unexpected method " + req.Method
		}

		err = encoder.Encode(reply)
		if err != nil {
			return err
		}
	}
}

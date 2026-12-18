package incus

import (
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// TestGetOperationUUIDs checks that GetOperationUUIDs returns the operations of every status the server lists.
func TestGetOperationUUIDs(t *testing.T) {
	cases := []struct {
		name     string
		metadata string
		want     []string
	}{
		{
			name:     "multiple_statuses",
			metadata: `{"running": ["/1.0/operations/r1", "/1.0/operations/r2"], "success": ["/1.0/operations/s1"], "failure": ["/1.0/operations/f1"]}`,
			want:     []string{"r1", "r2", "s1", "f1"},
		},
		{
			name:     "empty",
			metadata: `{}`,
			want:     []string{},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET /1.0/operations", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: json.RawMessage(c.metadata)})
			})

			srv := httptest.NewTLSServer(mux)
			t.Cleanup(srv.Close)

			cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
			client, err := ConnectIncus(srv.URL, &ConnectionArgs{TLSServerCert: string(cert), SkipGetEvents: true, SkipGetServer: true, HTTPClient: &http.Client{Timeout: 10 * time.Second}})
			require.NoError(t, err)

			t.Cleanup(func() {
				client.Disconnect()
				srv.CloseClientConnections()
			})

			uuids, err := client.GetOperationUUIDs()
			require.NoError(t, err)
			require.ElementsMatch(t, c.want, uuids)
		})
	}
}

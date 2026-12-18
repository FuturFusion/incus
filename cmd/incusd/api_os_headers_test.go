package main

import (
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestOSProxyContentType checks that a proxied IncusOS response carries only the content type sent by IncusOS.
func TestOSProxyContentType(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
	}{
		{
			name:        "gzip",
			contentType: "application/gzip",
		},
		{
			name:        "octet_stream",
			contentType: "application/octet-stream",
		},
		{
			name:        "json",
			contentType: "application/json",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const expectedBody = "IncusOS response\n"
			fixture := newOSProxyTestFixture(t, tt.contentType, expectedBody)

			resp := fixture.render(t)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, expectedBody, string(body))
			require.Equal(t, []string{tt.contentType}, resp.Header.Values("Content-Type"))
		})
	}
}

package incus

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// issue679Body is an answer's body that counts how often it is closed.
type issue679Body struct {
	*strings.Reader

	closed int
}

// Close counts the calls.
func (b *issue679Body) Close() error {
	b.closed++

	return nil
}

// issue679Transport answers every request with the same status and body, or with an error.
type issue679Transport struct {
	status int
	body   *issue679Body
	err    error
}

// RoundTrip returns the prepared answer.
func (t *issue679Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	_ = r.Body.Close()

	if t.err != nil {
		return nil, t.err
	}

	return &http.Response{StatusCode: t.status, Status: http.StatusText(t.status), Header: http.Header{}, Body: t.body, Request: r}, nil
}

// TestIssue679CreateInstanceTemplateFile checks that a failed request is returned as an error and that every answer is read and closed.
func TestIssue679CreateInstanceTemplateFile(t *testing.T) {
	errTransport := errors.New("connection lost")

	for _, tt := range []struct {
		name       string
		status     int
		body       string
		err        error
		wantError  string
		wantStatus int
	}{
		{name: "transport error", err: errTransport},
		{name: "success", status: http.StatusOK, body: `{"type":"sync","status":"Success","status_code":200,"metadata":{}}`},
		{name: "error with status 200", status: http.StatusOK, body: `{"type":"error","error":"Refused","error_code":500}`, wantError: "Refused"},
		{name: "error", status: http.StatusConflict, body: `{"type":"error","error":"Refused","error_code":409}`, wantError: "Refused", wantStatus: http.StatusConflict},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := &issue679Body{Reader: strings.NewReader(tt.body)}
			client, err := ConnectIncusHTTP(&ConnectionArgs{SkipGetServer: true}, &http.Client{Transport: &issue679Transport{status: tt.status, body: body, err: tt.err}})
			require.NoError(t, err)

			require.NotPanics(t, func() {
				err = client.CreateInstanceTemplateFile("c1", "hostname.tpl", strings.NewReader("template"))
			})

			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
				return
			}

			if tt.wantError == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tt.wantError)
			}

			if tt.wantStatus != 0 {
				require.True(t, api.StatusErrorCheck(err, tt.wantStatus), "the status is lost: %v", err)
			}

			require.Zero(t, body.Len(), "a part of the answer was not read")
			require.Equal(t, 1, body.closed)
		})
	}
}

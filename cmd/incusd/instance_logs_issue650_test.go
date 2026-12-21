package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"

	"github.com/lxc/incus/v7/internal/server/response"
)

// TestExecOutputConfined checks that no exec-output request leaves the instance through a symlink in place of the directory.
func (s *issue597Suite) TestExecOutputConfined() {
	vol, _ := s.vm()
	execOutput := filepath.Join(vol.MountPath(), "exec-output")

	for _, tt := range []struct {
		name    string
		handler func(d *Daemon, r *http.Request) response.Response
		method  string
		file    string
	}{
		{name: "list", handler: instanceExecOutputsGet, method: http.MethodGet},
		{name: "get", handler: instanceExecOutputGet, method: http.MethodGet, file: "exec_1.stdout"},
		{name: "delete", handler: instanceExecOutputDelete, method: http.MethodDelete, file: "exec_1.stdout"},
	} {
		s.Run(tt.name, func() {
			require := s.Require()

			err := os.RemoveAll(execOutput)
			require.NoError(err)

			send := func() *httptest.ResponseRecorder {
				r := httptest.NewRequest(tt.method, "/1.0/instances/v1/logs/exec-output", nil)
				r.SetPathValue("name", "v1")
				r.SetPathValue("file", tt.file)

				w := httptest.NewRecorder()
				err := tt.handler(s.d, r).Render(w)
				require.NoError(err)
				require.False(vol.MountInUse(), "the volume is still mounted")

				return w
			}

			// Without any recorded output there is nothing to find.
			require.Equal(http.StatusNotFound, send().Code)

			outside := s.T().TempDir()
			outsideFile := filepath.Join(outside, "exec_1.stdout")
			err = os.WriteFile(outsideFile, []byte("outside"), 0o600)
			require.NoError(err)

			err = os.Symlink(outside, execOutput)
			require.NoError(err)

			w := send()
			s.NotEqual(http.StatusOK, w.Code)
			s.NotContains(w.Body.String(), "exec_1.stdout")
			s.NotContains(w.Body.String(), "outside")
			s.FileExists(outsideFile)
		})
	}
}

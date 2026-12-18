package main

import (
	"net/http"
	"time"

	"github.com/lxc/incus/v7/shared/api"
)

func (s *issue392ImageSuite) TestIssue473ImageReuse() {
	f, cleanup := s.newFixture()
	defer cleanup()

	for _, tc := range []struct {
		name     string
		projects []string
		server   bool
		denied   bool
		download bool
	}{
		{"private-prefix", []string{"b"}, false, true, false},
		{"prove-remote-access", []string{"b"}, true, false, true},
		{"trusted-inheritance", []string{"b", "c"}, true, false, false},
		{"unix", nil, true, false, false},
	} {
		s.Run(tc.name, func() {
			img := f.remote("issue473-" + tc.name)
			img.Public = false
			_, err := f.seed("default", img, true, false, time.Unix(1000, 0))
			s.Require().NoError(err)
			f.setAlias(img)
			r := issue392Request("b")
			if tc.projects != nil {
				r = issue473TLSRequest(s.T(), s.d, http.MethodPost, "/1.0/images?project=b", nil, tc.projects, true)
			}

			args := imageDownloadArgs{ProjectName: "b", Alias: img.Fingerprint[:8], Type: "container", Budget: -1}
			if tc.server {
				args = f.cacheArgs("b")
				args.PreferCached = false
			}

			_, before, err := f.observations()
			s.Require().NoError(err)
			info, _, err := s.download(f, r, args)
			if tc.denied {
				s.Require().True(api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
				s.Nil(info)
				s.assertMissing(f, "b", img.Fingerprint)
			} else {
				s.Require().NoError(err)
				s.Require().NotNil(info)
				s.Equal(img.Fingerprint, info.Fingerprint)
				s.assertStored(f, "b", img.Fingerprint, []int64{f.st.DB.Cluster.GetNodeID()}, "")
			}

			_, after, err := f.observations()
			s.Require().NoError(err)
			if tc.download {
				s.Equal([]string{img.Fingerprint + "?project="}, after[len(before):])
			} else {
				s.Len(after, len(before))
			}
		})
	}
}

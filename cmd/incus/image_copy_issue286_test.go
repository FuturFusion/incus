//go:build !windows

package main

import (
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
	"github.com/lxc/incus/v7/shared/osarch"
)

const issue286Timeout = 20 * time.Second

// issue286Remote is a fake Incus server for image copies whose operations complete at once.
type issue286Remote struct {
	path string

	mu         sync.Mutex
	images     map[string]api.Image
	files      map[string][]byte
	aliases    map[string]string
	requests   []string
	posts      []api.ImagesPost
	uploads    []string
	puts       []api.ImagePut
	opMetadata map[string]map[string]any
	operations int
	websockets []*websocket.Conn
}

// issue286NewRemote starts the fake server on a unix socket.
func issue286NewRemote(t *testing.T, dir string, name string) *issue286Remote {
	t.Helper()

	r := &issue286Remote{path: filepath.Join(dir, name+".socket"), images: map[string]api.Image{}, files: map[string][]byte{}, aliases: map[string]string{}, opMetadata: map[string]map[string]any{}}

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	syncReply := func(w http.ResponseWriter, metadata any) {
		data, _ := json.Marshal(metadata)
		reply(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
	}

	notFound := func(w http.ResponseWriter) {
		reply(w, http.StatusNotFound, api.Response{Type: api.ErrorResponse, Code: http.StatusNotFound, Error: "Image not found"})
	}

	operation := func(id string) api.Operation {
		r.mu.Lock()
		defer r.mu.Unlock()

		return api.Operation{ID: id, Class: api.OperationClassTask, Status: api.Success.String(), StatusCode: api.Success, Metadata: r.opMetadata[id]}
	}

	opReply := func(w http.ResponseWriter, metadata map[string]any) {
		r.mu.Lock()
		r.operations++
		id := fmt.Sprintf("%s-op-%d", name, r.operations)
		r.opMetadata[id] = metadata
		r.mu.Unlock()

		data, _ := json.Marshal(operation(id))
		reply(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + id, Metadata: data})
	}

	// Resolve a full or partial fingerprint, as the server's database does, never an alias.
	lookup := func(prefix string) (api.Image, bool) {
		r.mu.Lock()
		defer r.mu.Unlock()

		for fingerprint, image := range r.images {
			if prefix != "" && strings.HasPrefix(fingerprint, prefix) {
				return image, true
			}
		}

		return api.Image{}, false
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		server := api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: []string{"images_push_relay", "image_import_alias", "image_create_aliases"}, Auth: "trusted", APIVersion: "1.0"}}
		server.Environment.ServerName = name
		server.Environment.Addresses = []string{"127.0.0.1:8443"}
		syncReply(w, server)
	})

	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, req *http.Request) {
		upgrader := websocket.Upgrader{HandshakeTimeout: issue286Timeout, CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := upgrader.Upgrade(w, req, nil)
		if err != nil {
			return
		}

		r.mu.Lock()
		r.websockets = append(r.websockets, conn)
		r.mu.Unlock()
	})

	mux.HandleFunc("GET /1.0/images/{rest...}", func(w http.ResponseWriter, req *http.Request) {
		rest := req.PathValue("rest")

		aliasName, isAlias := strings.CutPrefix(rest, "aliases/")
		if isAlias {
			r.mu.Lock()
			target, ok := r.aliases[aliasName]
			r.mu.Unlock()

			if !ok {
				notFound(w)
				return
			}

			syncReply(w, api.ImageAliasesEntry{Name: aliasName, Type: "container", ImageAliasesEntryPut: api.ImageAliasesEntryPut{Target: target}})
			return
		}

		fingerprint, export := strings.CutSuffix(rest, "/export")
		image, ok := lookup(fingerprint)
		if !ok {
			notFound(w)
			return
		}

		if !export {
			syncReply(w, image)
			return
		}

		r.mu.Lock()
		data := r.files[image.Fingerprint]
		r.mu.Unlock()

		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", "attachment; filename="+image.Fingerprint+".tar.xz")
		_, _ = w.Write(data)
	})

	mux.HandleFunc("POST /1.0/images/{fingerprint}/export", func(w http.ResponseWriter, req *http.Request) {
		_, ok := lookup(req.PathValue("fingerprint"))
		if !ok {
			notFound(w)
			return
		}

		opReply(w, nil)
	})

	mux.HandleFunc("POST /1.0/images", func(w http.ResponseWriter, req *http.Request) {
		contentType, params, _ := mime.ParseMediaType(req.Header.Get("Content-Type"))
		if contentType == "application/json" {
			post := api.ImagesPost{}
			_ = json.NewDecoder(req.Body).Decode(&post)

			r.mu.Lock()
			r.posts = append(r.posts, post)
			r.mu.Unlock()

			opReply(w, map[string]any{"secret": "issue286"})
			return
		}

		// Record the upload and register the image with properties the source doesn't have.
		hash := sha256.New()
		upload := "header:" + req.Header.Get("X-Incus-filename")
		if contentType == "multipart/form-data" {
			upload = ""
			reader := multipart.NewReader(req.Body, params["boundary"])
			for {
				part, err := reader.NextPart()
				if err != nil {
					break
				}

				upload = strings.TrimSpace(upload + " " + part.FormName() + ":" + part.FileName())
				_, _ = io.Copy(hash, part)
			}
		} else {
			_, _ = io.Copy(hash, req.Body)
		}

		fingerprint := fmt.Sprintf("%x", hash.Sum(nil))

		r.mu.Lock()
		r.uploads = append(r.uploads, upload)
		r.images[fingerprint] = api.Image{Fingerprint: fingerprint, ImagePut: api.ImagePut{Properties: map[string]string{"os": "uploaded"}}}
		r.mu.Unlock()

		opReply(w, map[string]any{"fingerprint": fingerprint})
	})

	mux.HandleFunc("PUT /1.0/images/{fingerprint}", func(w http.ResponseWriter, req *http.Request) {
		put := api.ImagePut{}
		_ = json.NewDecoder(req.Body).Decode(&put)

		r.mu.Lock()
		r.puts = append(r.puts, put)
		r.mu.Unlock()

		syncReply(w, nil)
	})

	for _, pattern := range []string{"GET /1.0/operations/{id}", "GET /1.0/operations/{id}/wait"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, req *http.Request) { syncReply(w, operation(req.PathValue("id"))) })
	}

	mux.HandleFunc("DELETE /1.0/operations/{id}", func(w http.ResponseWriter, _ *http.Request) { syncReply(w, nil) })

	// Record every change and every export asked of the server.
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || strings.HasSuffix(req.URL.Path, "/export") {
			r.mu.Lock()
			r.requests = append(r.requests, req.Method+" "+req.URL.Path)
			r.mu.Unlock()
		}

		mux.ServeHTTP(w, req)
	})

	listener, err := net.Listen("unix", r.path)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(handler)
	_ = srv.Listener.Close()
	srv.Listener = listener
	srv.Start()
	t.Cleanup(func() {
		srv.Close()

		r.mu.Lock()
		for _, conn := range r.websockets {
			_ = conn.Close()
		}

		r.mu.Unlock()
	})

	return r
}

// addImage stores a source image and an alias pointing at it.
func (r *issue286Remote) addImage(image api.Image, data []byte, alias string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.images[image.Fingerprint] = image
	r.files[image.Fingerprint] = data
	r.aliases[alias] = image.Fingerprint
}

// recorded returns the requests, the JSON image posts, the uploads and the image updates the server received.
func (r *issue286Remote) recorded() ([]string, []api.ImagesPost, []string, []api.ImagePut) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string{}, r.requests...), append([]api.ImagesPost{}, r.posts...), append([]string{}, r.uploads...), append([]api.ImagePut{}, r.puts...)
}

// issue286Copy runs "incus image copy" with the given setup and arguments, bounded by issue286Timeout.
func issue286Copy(t *testing.T, conf *cliconfig.Config, setup func(c *cmdImageCopy), args ...string) error {
	t.Helper()

	c := cmdImageCopy{global: &cmdGlobal{conf: conf, flagQuiet: true}}
	c.image = &cmdImage{global: c.global}
	cmd := c.command()
	setup(&c)

	result := make(chan error, 1)
	go func() {
		result <- c.run(cmd, args)
	}()

	select {
	case err := <-result:
		return err
	case <-time.After(issue286Timeout):
		require.FailNow(t, "The image copy did not finish in time")
	}

	return nil
}

// TestImageCopyIssue286PublicAlias copies a public image by alias or fingerprint prefix from an Incus server.
func TestImageCopyIssue286PublicAlias(t *testing.T) {
	data := []byte("unified image tarball")
	fingerprint := fmt.Sprintf("%x", sha256.Sum256(data))

	rows := []struct {
		name       string
		mode       string
		image      string
		autoUpdate bool
		wantSource string
	}{
		{name: "pull", mode: "pull", image: "web", autoUpdate: true},
		{name: "unknown-mode", mode: "issue286", image: "web"},
		{name: "push", mode: "push", image: "web", wantSource: "POST /1.0/images/" + fingerprint + "/export"},
		{name: "relay", mode: "relay", image: "web", wantSource: "GET /1.0/images/" + fingerprint + "/export"},
		{name: "relay-fingerprint", mode: "relay", image: fingerprint[:12], wantSource: "GET /1.0/images/" + fingerprint + "/export"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			src := issue286NewRemote(t, dir, "src")
			dst := issue286NewRemote(t, dir, "dst")
			src.addImage(api.Image{Fingerprint: fingerprint, Filename: "web.tar.xz", Type: "container", ImagePut: api.ImagePut{Public: true, Properties: map[string]string{"os": "web"}}}, data, "web")

			conf := &cliconfig.Config{DefaultRemote: "src", ConfigDir: t.TempDir(), Remotes: map[string]cliconfig.Remote{
				"src": {Addrs: []string{"unix://" + src.path}, Protocol: "incus"},
				"dst": {Addrs: []string{"unix://" + dst.path}, Protocol: "incus"},
			}}

			err := issue286Copy(t, conf, func(c *cmdImageCopy) {
				c.flagMode = row.mode
				c.flagAutoUpdate = row.autoUpdate
			}, "src:"+row.image, "dst:")
			require.NoError(t, err)

			srcRequests, _, _, _ := src.recorded()
			_, dstPosts, dstUploads, _ := dst.recorded()

			// Every pull, including one in an unknown mode, still names the alias so that the target follows it.
			if row.wantSource == "" {
				require.Len(t, dstPosts, 1)
				require.Equal(t, "pull", dstPosts[0].Source.Mode)
				require.Equal(t, "web", dstPosts[0].Source.Fingerprint)
				require.Equal(t, row.autoUpdate, dstPosts[0].AutoUpdate)
				return
			}

			require.Contains(t, srcRequests, row.wantSource)

			// A unified relay upload carries the source record's filename, not the export's file name.
			if row.mode == "relay" {
				require.Equal(t, []string{"header:web.tar.xz"}, dstUploads)
			}
		})
	}
}

// TestImageCopyIssue286SimpleStreamsRelay copies a split virtual machine image from a SimpleStreams server.
func TestImageCopyIssue286SimpleStreamsRelay(t *testing.T) {
	meta := []byte("vm metadata tarball")
	root := []byte("vm disk image")
	fingerprint := fmt.Sprintf("%x", sha256.Sum256(append(append([]byte{}, meta...), root...)))
	expiry := time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC)

	// The catalog only lists the short alias for images of the local architecture.
	architecture, err := osarch.ArchitectureGetLocal()
	require.NoError(t, err)

	index := `{"format":"index:1.0","index":{"images":{"datatype":"image-downloads","path":"streams/v1/images.json","format":"products:1.0","products":["probe:vm:default"]}}}`
	products := fmt.Sprintf(`{"content_id":"images","datatype":"image-downloads","format":"products:1.0","products":{"probe:vm:default":{"aliases":"probe/vm","arch":%q,"os":"Probe","release":"vm","release_title":"vm","support_eol":%q,"versions":{"20260101_00:00":{"items":{"incus.tar.xz":{"ftype":"incus.tar.xz","path":"images/probe/incus.tar.xz","sha256":"%x","size":%d,"combined_disk-kvm-img_sha256":"%s"},"disk.qcow2":{"ftype":"disk-kvm.img","path":"images/probe/disk.qcow2","sha256":"%x","size":%d}}}}}}}`, architecture, expiry.Format("2006-01-02"), sha256.Sum256(meta), len(meta), fingerprint, sha256.Sum256(root), len(root))

	var mu sync.Mutex
	catalogRequests := 0
	serve := func(body []byte) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			catalogRequests++
			mu.Unlock()

			_, _ = w.Write(body)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /streams/v1/index.json", serve([]byte(index)))
	mux.HandleFunc("GET /streams/v1/images.json", serve([]byte(products)))
	mux.HandleFunc("GET /images/probe/incus.tar.xz", serve(meta))
	mux.HandleFunc("GET /images/probe/disk.qcow2", serve(root))
	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)

	rows := []struct {
		name  string
		mode  string
		image string
		vm    bool
	}{
		{name: "relay-alias", mode: "relay", image: "probe/vm", vm: true},
		{name: "relay-fingerprint", mode: "relay", image: fingerprint[:12]},
		{name: "pull", mode: "pull", image: "probe/vm", vm: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dst := issue286NewRemote(t, t.TempDir(), "dst")

			conf := &cliconfig.Config{DefaultRemote: "dst", ConfigDir: t.TempDir(), Remotes: map[string]cliconfig.Remote{
				"ss":  {Addrs: []string{server.URL}, Protocol: "simplestreams", Public: true},
				"dst": {Addrs: []string{"unix://" + dst.path}, Protocol: "incus"},
			}}

			require.NoError(t, os.MkdirAll(conf.ConfigPath("servercerts"), 0o755))
			require.NoError(t, os.WriteFile(conf.ServerCertPath("ss"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o644))

			mu.Lock()
			before := catalogRequests
			mu.Unlock()

			err := issue286Copy(t, conf, func(c *cmdImageCopy) {
				c.flagMode = row.mode
				c.flagVM = row.vm
			}, "ss:"+row.image, "dst:")
			require.NoError(t, err)

			mu.Lock()
			after := catalogRequests
			mu.Unlock()

			_, dstPosts, dstUploads, dstPuts := dst.recorded()

			// A pull leaves the alias to the target and doesn't read the catalog itself.
			if row.mode == "pull" {
				require.Len(t, dstPosts, 1)
				require.Equal(t, "probe/vm", dstPosts[0].Source.Fingerprint)
				require.Equal(t, "virtual-machine", dstPosts[0].Source.ImageType)
				require.Equal(t, before, after)
				return
			}

			require.Equal(t, []string{"metadata:incus.tar.xz rootfs.img:incus.tar.xz"}, dstUploads)
			require.Len(t, dstPuts, 1)
			require.Equal(t, "Probe", dstPuts[0].Properties["os"])
			require.True(t, dstPuts[0].ExpiresAt.Equal(expiry))
		})
	}
}

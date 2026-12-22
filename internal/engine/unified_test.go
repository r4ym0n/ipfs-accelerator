package engine

import (
	"context"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	"github.com/ipfs/go-cid"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestPublicModes(t *testing.T) {
	const id = "QmdY2JwMcMLKGHF7ZwEXcMBqsaCzK3dJZSgrGnHYK12aeg"
	socket := filepath.Join(t.TempDir(), "u.sock")
	origin := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ipfs/"+id {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, "original")
	})
	standard := UnifiedGateway(origin, socket, false)
	aggressive := UnifiedGateway(origin, socket, true)
	check := func(h http.Handler, path, expected string) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || w.Body.String() != expected {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
	}
	check(aggressive, "/ipfs/"+id, "original")
	check(standard, "/ipfs_v2/"+id, "original")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/auto/"+id {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("X-Content-Kind", "logo")
		io.WriteString(w, "thumbnail")
	})}
	defer srv.Close()
	go srv.Serve(l)
	check(standard, "/ipfs/"+id, "original")
	check(standard, "/ipfs_v2/"+id, "thumbnail")
	check(aggressive, "/ipfs/"+id, "thumbnail")
	for _, path := range []string{"/ipfs_v2/" + id + "/x", "/ipfs_v2/" + id + "?x", "/ipfs_v2/bad", "/logo/" + id, "/v1/warm"} {
		w := httptest.NewRecorder()
		aggressive.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code < 400 {
			t.Fatal(path, w.Code)
		}
	}
}

func TestUnifiedDirectoryLogo(t *testing.T) {
	child := dag.NewRawNode([]byte("image"))
	root := dag.NodeWithData(unixfs.FolderPBData())
	if err := root.AddNodeLink("logo.png", child); err != nil {
		t.Fatal(err)
	}
	g, err := newGateway("http://127.0.0.1:8080", func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	if err != nil {
		t.Fatal(err)
	}
	paths := newPaths(nil, g)
	paths.load = func(ctx context.Context, c cid.Cid) ([]byte, error) { return root.RawData(), nil }
	socket := filepath.Join(t.TempDir(), "logo.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/auto/"+child.Cid().String() {
			t.Error("wrong child", r.URL.Path)
		}
		w.Header().Set("X-Content-Kind", "logo")
		w.Write([]byte("preview"))
	})}
	defer srv.Close()
	go srv.Serve(ln)
	handler := UnifiedGateway(g, socket, false)
	get := func(name string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs_v2/"+root.Cid().String()+"/"+name, nil))
		return w
	}
	if get("logo.png").Code != 404 {
		t.Fatal("paths must be opt-in")
	}
	g.paths = paths
	w := get("logo.png")
	if w.Code != 200 || w.Header().Get("X-Resolved-Cid") != child.Cid().String() || w.Body.String() != "preview" {
		t.Fatal(w)
	}
	for _, bad := range []string{"missing", "../logo.png", "%2f", "logo.png?x=1"} {
		if get(bad).Code != 404 {
			t.Error("invalid path", bad)
		}
	}
}

package engine

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	"github.com/ipfs/go-cid"
)

func TestUnixFSExactPaths(t *testing.T) {
	body := []byte("0123456789")
	raw := dag.NewRawNode(body)
	child := dag.NodeWithData(unixfs.FolderPBData())
	if e := child.AddNodeLink("photo 1.png", raw); e != nil {
		t.Fatal(e)
	}
	root := dag.NodeWithData(unixfs.FolderPBData())
	if e := root.AddNodeLink("album", child); e != nil {
		t.Fatal(e)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ipfs/"+raw.Cid().String() {
			t.Error("unexpected request", r.URL.Path)
		}
		w.Write(body)
	}))
	defer up.Close()
	g, e := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	if e != nil {
		t.Fatal(e)
	}
	prefix := "/ipfs/" + root.Cid().String() + "/"
	get := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", prefix+path, nil)
		r.Header.Set("Range", "bytes=2-5")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		return w
	}
	path := "album/photo%201.png"
	if w := get(path); w.Code != 404 {
		t.Fatal("disabled", w.Code)
	}
	p := newPaths(nil, g)
	var loads atomic.Int32
	p.load = func(ctx context.Context, c cid.Cid) ([]byte, error) {
		loads.Add(1)
		switch c {
		case root.Cid():
			return root.RawData(), nil
		case child.Cid():
			return child.RawData(), nil
		}
		t.Error("unexpected directory")
		return nil, io.EOF
	}
	g.paths = p
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			w := get(path)
			if w.Code != 206 || w.Body.String() != "2345" || w.Header().Get("X-Resolved-Cid") != raw.Cid().String() || w.Header().Get("X-UnixFS-Size") != "10" {
				t.Errorf("bad path response %d %v", w.Code, w.Header())
			}
		})
	}
	wg.Wait()
	if loads.Load() != 2 {
		t.Fatal("loads", loads.Load())
	}
	for _, bad := range []string{"album/wrong", "album/..", "album/%2e%2e", "album%2Fphoto", "album/%5c", "album//name", "album/photo%201.png?x=y", "album/photo%201.png/next", "a/b/c/d/e", ""} {
		if w := get(bad); w.Code != 404 {
			t.Error("bad segment accepted", bad, w.Code)
		}
	}
	if _, s := parseDir(root.Cid(), child.RawData()); s != 502 {
		t.Error("root mismatch")
	}
	if _, s := parseDir(raw.Cid(), body); s != 502 {
		t.Error("raw directory")
	}
}

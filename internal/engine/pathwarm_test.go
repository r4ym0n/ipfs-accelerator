package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

func TestWarmPathChain(t *testing.T) {
	image := dag.NewRawNode([]byte("child"))
	dir := dag.NodeWithData(unixfs.FolderPBData())
	root := dag.NodeWithData(unixfs.FolderPBData())
	if e := dir.AddNodeLink("photo 1.png", image); e != nil {
		t.Fatal(e)
	}
	if e := dir.AddNodeLink("other", dag.NewRawNode([]byte("other"))); e != nil {
		t.Fatal(e)
	}
	if e := root.AddNodeLink("album", dir); e != nil {
		t.Fatal(e)
	}
	p := newPaths(nil, nil)
	p.load = func(ctx context.Context, c cid.Cid) ([]byte, error) {
		switch c {
		case root.Cid():
			return root.RawData(), nil
		case dir.Cid():
			return dir.RawData(), nil
		}
		return nil, errors.New("unexpected lookup")
	}
	writes := make(chan cid.Cid, 10)
	launch := make(chan cid.Cid, 1)
	w := &pathWarmer{paths: p, api: "local", slots: make(chan struct{}, 2), store: func(_ context.Context, b blocks.Block) error { writes <- b.Cid(); return nil }, launch: func(c cid.Cid) { launch <- c }}
	ref := root.Cid().String() + "/album/photo%201.png"
	for _, prefix := range []string{"ipfs://", "https://example.org/ipfs/", "/ipfs/", ""} {
		c, names := imagePath(prefix + ref + "?size=1#x")
		if !c.Equals(root.Cid()) || len(names) != 2 || names[1] != "photo 1.png" {
			t.Fatal(prefix, names)
		}
	}
	for _, path := range []string{"../a", "a//b", "a%2fb", "a%5Cb", "%2e%2e", "x/%252f", "x/", "a/b/c/d/e"} {
		if c, _ := imagePath("ipfs://" + root.Cid().String() + "/" + path); c.Defined() {
			t.Fatal(path)
		}
	}
	meta := dag.NewRawNode([]byte(`{"image":"ipfs://` + ref + `"}`))
	w.early(meta)
	select {
	case c := <-launch:
		if !c.Equals(image.Cid()) {
			t.Fatal(c)
		}
	case <-time.After(time.Second):
		t.Fatal("missing early")
	}
	check := func() {
		t.Helper()
		if len(writes) != 2 || !(<-writes).Equals(root.Cid()) || !(<-writes).Equals(dir.Cid()) {
			t.Fatal("directory chain missing")
		}
	}
	check()
	req := func(s string) *httptest.ResponseRecorder {
		b, _ := json.Marshal(map[string]string{"api": "local", "ref": "ipfs://" + s})
		out := httptest.NewRecorder()
		w.ServeHTTP(out, httptest.NewRequest(http.MethodPost, "/v1/resolve-path", bytes.NewReader(b)))
		return out
	}
	out := req(ref)
	var a pathReceipt
	if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &a) != nil || a.Child != image.Cid().String() || len(a.Directories) != 2 {
		t.Fatal(out.Code, a)
	}
	check()
	if req(ref+"bad").Code != 404 || len(writes) != 0 {
		t.Fatal("missing file")
	}
	w.store = func(context.Context, blocks.Block) error { return errors.New("disk failure") }
	if req(ref).Code != 502 {
		t.Fatal("accepted incomplete write")
	}
}

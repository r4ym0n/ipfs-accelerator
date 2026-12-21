package engine

import (
	"bytes"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	"github.com/ipfs/go-cid"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestLastMissingLeaf(t *testing.T) {
	a, b := dag.NewRawNode([]byte("abc")), dag.NewRawNode([]byte("de"))
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, size := range []uint64{3, 2, 3} {
		fs.AddBlockSize(size)
	}
	encoded, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(encoded)
	for _, n := range []*dag.RawNode{a, b, a} {
		if e := root.AddNodeLink("", n); e != nil {
			t.Fatal(e)
		}
	}
	f := &flight{started: time.Now(), done: make(chan struct{})}
	f.noteBlock(root)
	f.bytes.Add(int64(len(root.RawData())))
	if c, _ := f.lastLeaf(root.Cid()); c.Defined() {
		t.Fatal("multiple missing")
	}
	f.noteBlock(b)
	target, blocks := f.lastLeaf(root.Cid())
	if !target.Equals(a.Cid()) {
		t.Fatal(target)
	}
	if assembleLeaf(root.Cid(), target, blocks, []byte("bad")) != nil {
		t.Fatal("corrupted leaf accepted")
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	g, _ := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_warm" })
	g.fallback = newFallback()
	g.fallback.leaf = true
	g.fallback.delay = time.Millisecond
	var calls atomic.Int32
	g.fallback.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/ipfs/"+a.Cid().String() {
			t.Error("wrong block")
		}
		calls.Add(1)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(a.RawData()))}, nil
	})
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+root.Cid().String(), nil))
	if w.Code != 200 || w.Body.String() != "abcdeabc" || calls.Load() != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	f.noteBlock(a)
	if c, _ := f.lastLeaf(root.Cid()); c.Defined() {
		t.Fatal("already complete")
	}
}

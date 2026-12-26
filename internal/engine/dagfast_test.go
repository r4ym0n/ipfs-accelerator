package engine

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

type fixtureNodes struct {
	nodes map[cid.Cid]blocks.Block
}

func fixtureDAG(t *testing.T, parts ...[]byte) (*dag.ProtoNode, *fixtureNodes) {
	t.Helper()
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, b := range parts {
		fs.AddBlockSize(uint64(len(b)))
	}
	encoded, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(encoded)
	fixture := &fixtureNodes{nodes: map[cid.Cid]blocks.Block{}}
	for _, b := range parts {
		node := dag.NewRawNode(b)
		if err := root.AddNodeLink("", node); err != nil {
			t.Fatal(err)
		}
		fixture.nodes[node.Cid()] = node
	}
	fixture.nodes[root.Cid()] = root
	return root, fixture
}

func testDAG(t *testing.T, parts ...[]byte) *dag.ProtoNode {
	root, _ := fixtureDAG(t, parts...)
	return root
}

func TestFlatHTTP(t *testing.T) {
	root := testDAG(t, []byte("ab"), []byte("cd"), []byte("ab"))
	f := &flight{}
	f.noteBlock(root)
	if f.planFile(root.Cid(), 5) != nil {
		t.Fatal("limit")
	}
	p := f.planFile(root.Cid(), 6)
	if p == nil {
		t.Fatal("missing plan")
	}
	fb := newFallback()
	for _, input := range []string{"abcdab", "abcdaa", "cdabab", "abcd", "abcdabc"} {
		fb.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.RawQuery != "" || r.URL.Path != "/ipfs/"+root.Cid().String() {
				t.Error(r.URL)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString(input))}, nil
		})
		data, _ := fb.read(t.Context(), root.Cid(), p)
		if (data != nil) != (input == "abcdab") {
			t.Fatal(input)
		}
	}
}

func TestFlatPlanFindsRootAfterSpeculativeLeaves(t *testing.T) {
	root := testDAG(t, []byte("ab"), []byte("cd"))
	f := &flight{}
	f.noteBlock(dag.NewRawNode([]byte("ab")))
	f.noteBlock(root)
	p := f.planFile(root.Cid(), 4)
	if p == nil || !p.verify([]byte("abcd")) {
		t.Fatal("missing plan")
	}
}

func TestLastLeafFindsRootAfterSpeculativeLeaves(t *testing.T) {
	root, fixture := fixtureDAG(t, []byte("ab"), []byte("cd"))
	f := &flight{}
	for _, b := range fixture.nodes {
		if b.Cid().Type() == cid.Raw {
			f.noteBlock(b)
			break
		}
	}
	f.noteBlock(root)
	missing, _ := f.lastLeaf(root.Cid())
	if !missing.Defined() || missing.Type() != cid.Raw {
		t.Fatal(missing)
	}
}

func TestWholeGatewayHedgeWhenOnlySpeculativeLeavesPresent(t *testing.T) {
	root := testDAG(t, []byte("a"), []byte("b"))
	f := &flight{started: time.Now(), done: make(chan struct{})}
	f.noteBlock(dag.NewRawNode([]byte("speculative")))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	g, e := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_early" })
	if e != nil {
		t.Fatal(e)
	}
	g.fallback = newFallback()
	g.fallback.whole = true
	g.fallback.wholeLimit = maxBytes
	g.fallback.delay = time.Millisecond
	rootSent := false
	g.fallback.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("format") == "raw" {
			rootSent = true
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(root.RawData()))}, nil
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("ab"))}, nil
	})
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+root.Cid().String(), nil))
	if w.Code != 200 || w.Body.String() != "ab" || !rootSent {
		t.Fatal(w.Code, w.Body.String(), rootSent)
	}
}

func TestWholeGatewayHedge(t *testing.T) {
	root := testDAG(t, []byte("a"), []byte("b"))
	f := &flight{started: time.Now(), done: make(chan struct{})}
	f.noteBlock(root)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	g, e := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_early" })
	if e != nil {
		t.Fatal(e)
	}
	g.fallback = newFallback()
	g.fallback.leaf = true
	g.fallback.whole = true
	g.fallback.delay = time.Millisecond
	g.fallback.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.RawQuery != "" {
			t.Error("expected whole file")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("ab"))}, nil
	})
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+root.Cid().String(), nil))
	if w.Code != 200 || w.Body.String() != "ab" || w.Header().Get("X-Accelerator-Winner") != "filebase" {
		t.Fatal(w.Code, w.Body.String())
	}
}

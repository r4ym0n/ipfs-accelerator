package engine

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

func TestGatewayFile(t *testing.T) {
	a, b := dag.NewRawNode([]byte("abc")), dag.NewRawNode([]byte("de"))
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, n := range []uint64{3, 2, 3} {
		fs.AddBlockSize(n)
	}
	buf, e := fs.GetBytes()
	if e != nil {
		t.Fatal(e)
	}
	root := dag.NodeWithData(buf)
	for _, n := range []*dag.RawNode{a, b, a} {
		if e = root.AddNodeLink("", n); e != nil {
			t.Fatal(e)
		}
	}
	if v, e := fileBytes(root.Cid(), []blocks.Block{root, b, a}); e != nil || string(v) != "abcdeabc" {
		t.Fatal(e, string(v))
	}
	if _, e := fileBytes(root.Cid(), []blocks.Block{root, b}); e == nil {
		t.Fatal("incomplete DAG")
	}
}
func TestGatewayReads(t *testing.T) {
	b := dag.NewRawNode([]byte("gateway-test"))
	path := "/ipfs/" + b.Cid().String()
	for _, test := range []struct {
		name   string
		status int
		fail   bool
		want   int
		winner string
	}{
		{"kubo", 200, true, 200, "kubo"}, {"fallback", 404, false, 200, "bitswap"}, {"both missing", 404, true, 404, "none"}, {"stream error", 200, false, 200, "bitswap"},
	} {
		t.Run(test.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != path || r.Header.Get("Authorization") != "" {
					t.Error("forwarded unrelated input")
				}
				w.Header().Set("Trailer", "X-Stream-Error")
				w.WriteHeader(test.status)
				w.Write(b.RawData())
				if test.name == "stream error" {
					w.Header().Set("X-Stream-Error", "truncated")
				}
			}))
			defer up.Close()
			p := &flights{active: make(map[cid.Cid]*flight)}
			h, e := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) {
				return p.start(c, true, hot, func(f *flight) {
					if test.fail {
						f.err = errors.New("missing")
					} else {
						f.blocks = []blocks.Block{b}
					}
				})
			})
			if e != nil {
				t.Fatal(e)
			}
			for _, method := range []string{"GET", "HEAD"} {
				r := httptest.NewRequest(method, path, nil)
				r.Header.Set("Authorization", "ignored")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != test.want || w.Header().Get("X-Accelerator-Winner") != test.winner {
					t.Fatalf("%d %v", w.Code, w.Header())
				}
				if w.Code == 200 && method == "GET" && w.Body.String() != "gateway-test" {
					t.Error("corrupt result")
				}
				if method == "HEAD" && w.Code == 200 && w.Body.Len() != 0 {
					t.Error("HEAD body")
				}
			}
		})
	}
}
func TestGatewayJoin(t *testing.T) {
	b := dag.NewRawNode([]byte("shared"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	p := &flights{active: make(map[cid.Cid]*flight)}
	release := make(chan struct{})
	p.start(b.Cid(), false, false, func(f *flight) { <-release; f.blocks = []blocks.Block{b} })
	var launches atomic.Int32
	joined := make(chan struct{}, 2)
	h, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) {
		f, state := p.start(c, true, hot, func(f *flight) { launches.Add(1) })
		joined <- struct{}{}
		return f, state
	})
	replies := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
			replies <- w
		}()
	}
	for range 1 {
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Fatal("not joined")
		}
	}
	deadline := time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		j := h.active[b.Cid()]
		both := j != nil && j.readers == 2
		h.mu.Unlock()
		if both {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("second reader failed to join")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	for range 2 {
		w := <-replies
		if w.Body.String() != "shared" || w.Header().Get("X-Accelerator-Flight") != "join_warm" || launches.Load() != 0 {
			t.Fatal(w.Header())
		}
	}
}
func TestGatewayBoundary(t *testing.T) {
	if _, e := newGateway("https://example.org", nil); e == nil {
		t.Fatal("accepted remote")
	}
	h, _ := newGateway("http://127.0.0.1:8080", nil)
	c := dag.NewRawNode([]byte("test")).Cid().String()
	for _, p := range []string{"/v1/peers", "/api/v0/id", "/ipfs/" + c + "/path", "/ipfs/" + c + "?format=car", "/ipfs/no"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
		if w.Code < 400 {
			t.Fatal(p)
		}
	}
}

func TestRangeAndBadRaw(t *testing.T) {
	b := dag.NewRawNode([]byte("verified"))
	for _, corrupt := range []bool{false, true} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if corrupt {
				w.Write([]byte("wrong"))
				return
			}
			w.Write(b.RawData())
		}))
		h, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) { return nil, "busy" })
		w := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil)
		req.Header.Set("Range", "bytes=1-3")
		h.ServeHTTP(w, req)
		up.Close()
		if corrupt && w.Code != 502 {
			t.Fatal("bad raw response accepted")
		}
		if !corrupt && (w.Code != 206 || w.Body.String() != "eri") {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func TestGatewayFailedPeerDoesNotAbortKubo(t *testing.T) {
	b := dag.NewRawNode([]byte("native after miss"))
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.Write(b.RawData())
	}))
	defer up.Close()
	h, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) {
		if hot {
			return nil, "local_root"
		}
		f := &flight{started: time.Now(), done: make(chan struct{}), err: errors.New("miss")}
		close(f.done)
		close(release)
		return f, "start"
	})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
	if w.Code != 200 || w.Header().Get("X-Accelerator-Winner") != "kubo" {
		t.Fatal(w.Code)
	}
}

func TestGatewayLargeDAG(t *testing.T) {
	fs := unixfs.NewFSNode(unixfs.TFile)
	var leaves []*dag.RawNode
	for i := 0; i < 64; i++ {
		data := make([]byte, 256<<10)
		data[0] = byte(i)
		leaves = append(leaves, dag.NewRawNode(data))
		fs.AddBlockSize(uint64(len(data)))
	}
	raw, e := fs.GetBytes()
	if e != nil {
		t.Fatal(e)
	}
	root := dag.NodeWithData(raw)
	found := map[cid.Cid]blocks.Block{}
	for _, l := range leaves {
		if e := root.AddNodeLink("", l); e != nil {
			t.Fatal(e)
		}
		found[l.Cid()] = l
	}
	found[root.Cid()] = root
	if _, e := validate(root.Cid(), found); e == nil {
		t.Fatal("warm limit lost")
	}
	bs, e := validateLimit(root.Cid(), found, 16<<20)
	if e != nil {
		t.Fatal(e)
	}
	body, e := fileBytesLimit(root.Cid(), bs, 16<<20)
	if e != nil || len(body) != 16<<20 {
		t.Fatal(e, len(body))
	}
	for i := range leaves {
		if body[i<<18] != byte(i) {
			t.Fatal(i)
		}
	}
	if _, e := fileBytesLimit(root.Cid(), bs, (16<<20)-1); e == nil {
		t.Fatal("exceeded threshold")
	}
}

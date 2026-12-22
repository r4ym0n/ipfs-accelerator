package engine

import (
	"bytes"
	"context"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRecentBypassesBothDownloads(t *testing.T) {
	p := testPool()
	b := dag.NewRawNode([]byte("verified"))
	run := func(f *flight) {
		f.blocks = []blocks.Block{b}
		f.bytes.Store(int64(len(b.RawData())))
	}
	f, _ := p.launch(b.Cid(), "warm", false, run)
	<-f.done
	again, state := p.launch(b.Cid(), "speculative", false, run)
	if again != f || state != "recent" {
		t.Fatal(state)
	}
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unneeded Kubo request") }))
	defer up.Close()
	g, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) { return p.start(c, true, hot, run) })
	r := g.fetch(t.Context(), b.Cid())
	if r.winner != "cache" || !bytes.Equal(r.data, b.RawData()) {
		t.Fatal(r.winner)
	}
	if p.lookup(b.Cid(), time.Now().Add(time.Minute)) != nil || p.retained != 0 {
		t.Fatal("stale entry")
	}
}
func TestRecentBounds(t *testing.T) {
	p := testPool()
	now := time.Now()
	for i := range 310 {
		b := dag.NewRawNode([]byte{byte(i), byte(i >> 8)})
		f := &flight{blocks: []blocks.Block{b}}
		f.bytes.Store(2)
		f.writeErr = context.Canceled
		p.remember(b.Cid(), f, now)
		if p.lookup(b.Cid(), now) != nil {
			t.Fatal("failed write cached")
		}
		f.writeErr = nil
		p.remember(b.Cid(), f, now)
	}
	if len(p.recent) != 256 {
		t.Fatal(len(p.recent))
	}
	for i := range 10 {
		b := dag.NewRawNode([]byte{byte(i)})
		f := &flight{blocks: []blocks.Block{b}}
		f.bytes.Store(4 << 20)
		p.remember(b.Cid(), f, now)
	}
	if p.retained > recentBudget || len(p.recent) != 8 {
		t.Fatal(p.retained)
	}
}
func TestClassicPBRecovery(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("ab"), []byte("cd"))
	root = dag.NodeWithData(root.Data())
	for _, s := range []string{"ab", "cd"} {
		if err := root.AddNodeLink("", dag.NodeWithData(unixfs.FilePBData([]byte(s), 2))); err != nil {
			t.Fatal(err)
		}
	}
	f := new(flight)
	f.noteBlock(root)
	p := f.planFile(root.Cid(), 4)
	if p == nil || !p.verify([]byte("abcd")) || p.verify([]byte("abce")) {
		t.Fatal("bad PB verification")
	}
	fb := newFallback()
	fb.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("abcd"))}, nil
	})
	bs, e := f.recoverFlat(t.Context(), fb, root.Cid(), 4, func(b blocks.Block) error {
		got, _ := b.Cid().Prefix().Sum(b.RawData())
		if !got.Equals(b.Cid()) {
			t.Fatal("unverified leaf")
		}
		return nil
	})
	if e != nil || len(bs) != 3 {
		t.Fatal(e, len(bs))
	}
	body, e := fileBytes(root.Cid(), bs)
	if e != nil || string(body) != "abcd" {
		t.Fatal(e)
	}
}
func TestQueuedFallback(t *testing.T) {
	f := newFallback()
	b := dag.NewRawNode([]byte("ok"))
	f.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("ok"))}, nil
	})
	f.slots <- struct{}{}
	f.slots <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, s := f.readQueued(ctx, b.Cid(), nil, time.Second); s != "canceled" {
		t.Fatal(s)
	}
	if _, s := f.readQueued(t.Context(), b.Cid(), nil, time.Millisecond); s != "busy" {
		t.Fatal(s)
	}
	time.AfterFunc(10*time.Millisecond, func() { <-f.slots })
	if _, s := f.readQueued(t.Context(), b.Cid(), nil, time.Second); s != "ok" || len(f.slots) != 1 {
		t.Fatal(s)
	}
}

func TestTrustlessRootThenFile(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("ab"), []byte("cd"))
	for _, mode := range []string{"valid", "bad-root", "bad-file", "budget", "limit", "off"} {
		t.Run(mode, func(t *testing.T) {
			f := newFallback()
			f.host = "test.mypinata.cloud"
			f.whole = mode != "off"
			f.wholeLimit = 4
			if mode == "limit" {
				f.wholeLimit = 3
			}
			calls, charges := 0, 0
			f.reserve = func(context.Context) bool { charges++; return mode != "budget" || charges < 2 }
			f.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if len(f.slots) != 1 {
					t.Fatal("duplicate slot")
				}
				var data []byte
				if calls == 1 {
					if r.URL.RawQuery != "format=raw" {
						t.Fatal("raw root missing")
					}
					data = root.RawData()
					if mode == "bad-root" {
						data = []byte("wrong")
					}
				} else {
					if r.URL.RawQuery != "" {
						t.Fatal("expected file")
					}
					data = []byte("abcd")
					if mode == "bad-file" {
						data[0] = 'x'
					}
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(data))}, nil
			})
			out, why := f.get(t.Context(), root.Cid())
			if mode == "valid" {
				if string(out) != "abcd" || why != "root_and_file_verified" {
					t.Fatal(why)
				}
			} else if out != nil {
				t.Fatal("unexpected unverified response")
			}
			if mode == "budget" && (charges != 2 || why != "budget") {
				t.Fatal("budget not enforced")
			}
			if mode != "valid" && mode != "bad-file" && calls != 1 {
				t.Fatal("unnecessary request")
			}
			if len(f.slots) != 0 {
				t.Fatal("slot leaked")
			}
		})
	}
}

func TestVerifiedHTTPReuse(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("ab"), []byte("cd"))
	f := &flight{started: time.Now(), done: make(chan struct{})}
	f.noteBlock(root)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	g, _ := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_demand" })
	g.fallback = newFallback()
	g.fallback.whole = true
	g.fallback.delay = time.Millisecond
	g.fallback.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("abcd"))}, nil
	})
	for _, winner := range []string{"filebase", "cache"} {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+root.Cid().String(), nil))
		if w.Code != 200 || w.Body.String() != "abcd" || w.Header().Get("X-Accelerator-Winner") != winner {
			t.Fatal(w.Code, w.Header())
		}
	}
	if g.cachedFile(root.Cid(), time.Now().Add(time.Minute)) != nil {
		t.Fatal("expired")
	}
	g.keepFile(root.Cid(), readResult{gatewayReply: gatewayReply{data: []byte("abcd"), status: 200}, winner: "kubo"}, time.Now())
	if g.cachedFile(root.Cid(), time.Now()) != nil {
		t.Fatal("unverified Kubo response cached")
	}
}

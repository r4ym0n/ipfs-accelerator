package engine

import (
	"bytes"
	"context"
	msg "github.com/ipfs/boxo/bitswap/message"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type fixtureHost struct {
	host.Host
	mu     sync.Mutex
	counts []int
	nodes  map[cid.Cid]blocks.Block
	delay  map[cid.Cid]time.Duration
	s      *source
}
type fixtureStream struct {
	network.Stream
	h   *fixtureHost
	buf bytes.Buffer
}

func (h *fixtureHost) Connect(context.Context, peer.AddrInfo) error { return nil }
func (h *fixtureHost) NewStream(context.Context, peer.ID, ...protocol.ID) (network.Stream, error) {
	return &fixtureStream{h: h}, nil
}
func (s *fixtureStream) Write(b []byte) (int, error)      { return s.buf.Write(b) }
func (s *fixtureStream) Close() error                     { return nil }
func (s *fixtureStream) Reset() error                     { return nil }
func (s *fixtureStream) SetWriteDeadline(time.Time) error { return nil }
func (s *fixtureStream) CloseWrite() error {
	m, _, e := msg.FromNet(&s.buf)
	if e != nil {
		return e
	}
	h := s.h
	h.mu.Lock()
	defer h.mu.Unlock()
	h.counts = append(h.counts, len(m.Wantlist()))
	for _, x := range m.Wantlist() {
		if d := h.delay[x.Cid]; d > 0 {
			time.Sleep(d)
		}
		h.s.deliver(x.Cid, h.nodes[x.Cid])
	}
	return nil
}
func fixtureDAG(t *testing.T, parts ...[]byte) (*dag.ProtoNode, *fixtureHost) {
	t.Helper()
	h := &fixtureHost{s: &source{addr: peer.AddrInfo{ID: "one"}, waiting: make(map[cid.Cid]map[chan blocks.Block]bool)}, nodes: map[cid.Cid]blocks.Block{}, delay: map[cid.Cid]time.Duration{}}
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, b := range parts {
		fs.AddBlockSize(uint64(len(b)))
	}
	encoded, e := fs.GetBytes()
	if e != nil {
		t.Fatal(e)
	}
	root := dag.NodeWithData(encoded)
	for _, b := range parts {
		node := dag.NewRawNode(b)
		if e := root.AddNodeLink("", node); e != nil {
			t.Fatal(e)
		}
		h.nodes[node.Cid()] = node
	}
	h.nodes[root.Cid()] = root
	return root, h
}
func TestBatchWire19(t *testing.T) {
	var parts [][]byte
	for i := range 19 {
		parts = append(parts, bytes.Repeat([]byte{byte(i)}, 256<<10))
	}
	root, h := fixtureDAG(t, parts...)
	n := &Network{h: h, sources: map[peer.ID]*source{"one": h.s}}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	t.Setenv("IMAGE_PREFETCH_MB", "8")
	limit, e := fileLimit("IMAGE_PREFETCH_MB", 0)
	if e != nil {
		t.Fatal(e)
	}
	for _, mode := range []string{"0", "1", "guarded"} {
		t.Setenv("ENABLE_DAG_BATCH", mode)
		if mode == "guarded" {
			t.Setenv("ENABLE_DAG_BATCH", "1")
		}
		h.mu.Lock()
		h.counts = nil
		h.mu.Unlock()
		bs, _, e := n.fetch(ctx, root.Cid(), limit, mode == "guarded", func(blocks.Block) error { return nil })
		if e != nil {
			t.Fatal(e)
		}
		body, e := fileBytesLimit(root.Cid(), bs, limit)
		if e != nil || !bytes.Equal(body, bytes.Join(parts, nil)) {
			t.Fatal(e)
		}
		h.mu.Lock()
		t.Log(mode, h.counts)
		if mode == "1" && (len(h.counts) != 4 || h.counts[0] != 1 || h.counts[1] != 8 || h.counts[2] != 8 || h.counts[3] != 3) {
			t.Fatal(h.counts)
		}
		if mode != "1" && len(h.counts) != 20 {
			t.Fatal(h.counts)
		}
		h.mu.Unlock()
	}
	t.Setenv("IMAGE_PREFETCH_MB", "17")
	if _, e := fileLimit("IMAGE_PREFETCH_MB", 0); e == nil {
		t.Fatal("bad limit")
	}
}
func TestAdaptiveBatchRootLatency(t *testing.T) {
	for _, slow := range []bool{false, true} {
		root, h := fixtureDAG(t, []byte("a"), []byte("b"), []byte("c"))
		if slow {
			h.delay[root.Cid()] = 150 * time.Millisecond
		}
		n := &Network{h: h, sources: map[peer.ID]*source{"one": h.s}}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		t.Setenv("ENABLE_DAG_BATCH", "auto")
		if _, _, err := n.fetch(ctx, root.Cid(), maxBytes, false, func(blocks.Block) error { return nil }); err != nil {
			cancel()
			t.Fatal(err)
		}
		cancel()
		h.mu.Lock()
		counts := append([]int(nil), h.counts...)
		h.mu.Unlock()
		if slow && (len(counts) != 2 || counts[0] != 1 || counts[1] != 3) {
			t.Fatal("slow root should use one batch", counts)
		}
		if !slow && (len(counts) != 4 || counts[0] != 1 || counts[1] != 1 || counts[2] != 1 || counts[3] != 1) {
			t.Fatal("fast root should keep per-block race", counts)
		}
	}
}

func TestBatchSelective(t *testing.T) {
	a, b, c := dag.NewRawNode([]byte("a")), dag.NewRawNode([]byte("b")), dag.NewRawNode([]byte("c"))
	n := &Network{sources: map[peer.ID]*source{"a": {addr: peer.AddrInfo{ID: "a"}}, "b": {addr: peer.AddrInfo{ID: "b"}}}}
	out := make(chan batchReply, 3)
	send := func(ctx context.Context, s *source, ids []cid.Cid, q chan<- batchReply) {
		if s.addr.ID == "a" {
			q <- batchReply{a.Cid(), result{a, "a"}, nil}
			q <- batchReply{b.Cid(), result{nil, "a"}, nil}
			q <- batchReply{c.Cid(), result{a, "a"}, nil}
		} else {
			if len(ids) != 2 || ids[0] != b.Cid() || ids[1] != c.Cid() {
				t.Error("duplicate hedge", ids)
			}
			q <- batchReply{b.Cid(), result{b, "b"}, nil}
			q <- batchReply{c.Cid(), result{c, "b"}, nil}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	n.batch(ctx, []cid.Cid{a.Cid(), b.Cid(), c.Cid()}, "a", time.Second, send, out)
	for range 3 {
		x := <-out
		if x.err != nil || x.r.block.Cid() != x.c {
			t.Fatal(x)
		}
	}
}
func TestFlatHTTP(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("ab"), []byte("cd"), []byte("ab"))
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

func TestWholeGatewayHedge(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("a"), []byte("b"))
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

func TestBatchStalledPeer(t *testing.T) {
	a, b := dag.NewRawNode([]byte("a")), dag.NewRawNode([]byte("b"))
	n := &Network{sources: map[peer.ID]*source{"a": {addr: peer.AddrInfo{ID: "a"}}, "b": {addr: peer.AddrInfo{ID: "b"}}}}
	out := make(chan batchReply, 2)
	stopped := make(chan struct{})
	send := func(ctx context.Context, s *source, ids []cid.Cid, q chan<- batchReply) {
		if s.addr.ID == "a" {
			defer close(stopped)
			q <- batchReply{a.Cid(), result{a, "a"}, nil}
			<-ctx.Done()
			return
		}
		for _, id := range ids {
			if id == b.Cid() {
				q <- batchReply{b.Cid(), result{b, "b"}, nil}
			} else {
				q <- batchReply{a.Cid(), result{a, "b"}, nil}
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	n.batch(ctx, []cid.Cid{a.Cid(), b.Cid()}, "a", 20*time.Millisecond, send, out)
	for range 2 {
		if x := <-out; x.err != nil {
			t.Fatal(x.err)
		}
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("stalled peer still active")
	}
}

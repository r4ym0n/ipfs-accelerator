package retrieval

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
	"sync"
	"testing"
	"time"
)

type fixtureHost struct {
	host.Host
	mu        sync.Mutex
	counts    []int
	active    int
	maxActive int
	nodes     map[cid.Cid]blocks.Block
	delay     map[cid.Cid]time.Duration
	s         *source
	cancels   int
	noDeliver bool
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
	type job struct {
		c     cid.Cid
		b     blocks.Block
		delay time.Duration
	}
	var jobs []job
	h.mu.Lock()
	h.counts = append(h.counts, len(m.Wantlist()))
	for _, x := range m.Wantlist() {
		if x.Cancel {
			h.cancels++
			continue
		}
		if h.noDeliver {
			continue
		}
		jobs = append(jobs, job{x.Cid, h.nodes[x.Cid], h.delay[x.Cid]})
	}
	if len(jobs) > 0 {
		h.active++
		if h.active > h.maxActive {
			h.maxActive = h.active
		}
	}
	h.mu.Unlock()
	for _, j := range jobs {
		if j.delay > 0 {
			time.Sleep(j.delay)
		}
		h.s.deliver(j.c, j.b)
	}
	if len(jobs) > 0 {
		h.mu.Lock()
		h.active--
		h.mu.Unlock()
	}
	return nil
}
func fixtureDAG(t *testing.T, parts ...[]byte) (*dag.ProtoNode, *fixtureHost) {
	t.Helper()
	h := &fixtureHost{s: &source{addr: peer.AddrInfo{ID: "one"}, waiting: make(map[cid.Cid]map[chan blocks.Block]*TransferStats)}, nodes: map[cid.Cid]blocks.Block{}, delay: map[cid.Cid]time.Duration{}}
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

func flatBytes(t *testing.T, root cid.Cid, bs []blocks.Block, limit int) ([]byte, error) {
	t.Helper()
	byCID := map[cid.Cid]blocks.Block{}
	for _, b := range bs {
		byCID[b.Cid()] = b
	}
	top, ok := byCID[root]
	if !ok {
		t.Fatal("missing root")
	}
	nd, err := dag.DecodeProtobuf(top.RawData())
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	for _, link := range nd.Links() {
		b := byCID[link.Cid]
		if b == nil {
			t.Fatal("missing leaf")
		}
		out.Write(b.RawData())
	}
	if out.Len() > limit {
		t.Fatal("over limit")
	}
	return out.Bytes(), nil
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
	limit := 8 << 20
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
		body, e := flatBytes(t, root.Cid(), bs, limit)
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
		if _, _, err := n.fetch(ctx, root.Cid(), MaxBytes, false, func(blocks.Block) error { return nil }); err != nil {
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

func TestTransferStatsAndWireCancel(t *testing.T) {
	root, h := fixtureDAG(t, []byte("payload"))
	var target cid.Cid
	for c := range h.nodes {
		if !c.Equals(root.Cid()) {
			target = c
		}
	}
	n := &Network{h: h, sources: map[peer.ID]*source{"one": h.s}}
	stats := NewTransferStats()
	ctx, cancel := context.WithCancel(context.Background())
	ctx = WithTransferStats(ctx, stats)
	done := make(chan blocks.Block, 1)
	go func() { done <- n.ask(ctx, h.s, target) }()
	deadline := time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		ready := len(h.counts) > 0
		h.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("want not sent")
		}
		time.Sleep(time.Millisecond)
	}
	if b := <-done; b == nil {
		t.Fatal("missing fixture block")
	}
	cancel()
	snapshot := stats.Snapshot()
	if len(snapshot) != 1 {
		t.Fatalf("unexpected transfer peers: %#v", snapshot)
	}
	for _, row := range snapshot {
		if row.Blocks != 1 || row.Bytes != int64(len("payload")) {
			t.Fatalf("unexpected transfer stats: %#v", snapshot)
		}
	}

	h.noDeliver = true
	stats = NewTransferStats()
	ctx, cancel = context.WithCancel(context.Background())
	ctx = WithTransferStats(ctx, stats)
	go func() { done <- n.ask(ctx, h.s, target) }()
	deadline = time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		ready := len(h.counts) > 1
		h.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second want not sent")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	deadline = time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		cancels := h.cancels
		h.mu.Unlock()
		if cancels == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wire cancel not sent")
		}
		time.Sleep(time.Millisecond)
	}
	if b := <-done; b != nil {
		t.Fatal("canceled ask returned a block")
	}

	t.Setenv("ENGINE_PROVIDER_CANCEL", "0")
	h.mu.Lock()
	h.cancels = 0
	disabledWants := len(h.counts)
	h.mu.Unlock()
	ctx, cancel = context.WithCancel(context.Background())
	go func() { done <- n.ask(ctx, h.s, target) }()
	deadline = time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		ready := len(h.counts) > disabledWants
		h.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("disabled want not sent")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if b := <-done; b != nil {
		t.Fatal("disabled canceled ask returned a block")
	}
	h.mu.Lock()
	cancels := h.cancels
	h.mu.Unlock()
	if cancels != 0 {
		t.Fatal("wire cancel sent while disabled")
	}
}

func TestWireCancelWaitsForSharedWant(t *testing.T) {
	root, h := fixtureDAG(t, []byte("shared"))
	h.noDeliver = true
	var target cid.Cid
	for c := range h.nodes {
		if !c.Equals(root.Cid()) {
			target = c
		}
	}
	n := &Network{h: h, sources: map[peer.ID]*source{"one": h.s}}
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	done1 := make(chan blocks.Block, 1)
	done2 := make(chan blocks.Block, 1)
	go func() { done1 <- n.ask(ctx1, h.s, target) }()
	go func() { done2 <- n.ask(ctx2, h.s, target) }()
	deadline := time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		ready := len(h.counts) >= 2
		h.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("shared wants not sent")
		}
		time.Sleep(time.Millisecond)
	}
	cancel1()
	if b := <-done1; b != nil {
		t.Fatal("first canceled ask returned a block")
	}
	h.mu.Lock()
	cancels := h.cancels
	h.mu.Unlock()
	if cancels != 0 {
		t.Fatal("cancel dropped a shared want")
	}
	cancel2()
	if b := <-done2; b != nil {
		t.Fatal("second canceled ask returned a block")
	}
	h.mu.Lock()
	cancels = h.cancels
	h.mu.Unlock()
	if cancels != 1 {
		t.Fatalf("last shared want should send one cancel, got %d", cancels)
	}
}

func TestBatchSelective(t *testing.T) {
	a, b, c := dag.NewRawNode([]byte("a")), dag.NewRawNode([]byte("b")), dag.NewRawNode([]byte("c"))
	n := &Network{sources: map[peer.ID]*source{"a": {addr: peer.AddrInfo{ID: "a"}}, "b": {addr: peer.AddrInfo{ID: "b"}}}}
	out := make(chan batchReply, 3)
	send := func(ctx context.Context, s *source, ids []cid.Cid, q chan<- batchReply) {
		if s.addr.ID == "a" {
			q <- batchReply{a.Cid(), BlockResult{a, "a"}, nil}
			q <- batchReply{b.Cid(), BlockResult{nil, "a"}, nil}
			q <- batchReply{c.Cid(), BlockResult{a, "a"}, nil}
		} else {
			if len(ids) != 2 || ids[0] != b.Cid() || ids[1] != c.Cid() {
				t.Error("duplicate hedge", ids)
			}
			q <- batchReply{b.Cid(), BlockResult{b, "b"}, nil}
			q <- batchReply{c.Cid(), BlockResult{c, "b"}, nil}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	n.batch(ctx, []cid.Cid{a.Cid(), b.Cid(), c.Cid()}, "a", time.Second, send, out)
	for range 3 {
		x := <-out
		if x.err != nil || x.r.Block.Cid() != x.c {
			t.Fatal(x)
		}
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
			q <- batchReply{a.Cid(), BlockResult{a, "a"}, nil}
			<-ctx.Done()
			return
		}
		for _, id := range ids {
			if id == b.Cid() {
				q <- batchReply{b.Cid(), BlockResult{b, "b"}, nil}
			} else {
				q <- batchReply{a.Cid(), BlockResult{a, "b"}, nil}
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

func TestBatchDynamicLeafProvider(t *testing.T) {
	leaf := dag.NewRawNode([]byte("dynamic-leaf"))
	n := &Network{
		wantFeed: true,
		sources: map[peer.ID]*source{
			"a": {addr: peer.AddrInfo{ID: "a"}},
			"c": {addr: peer.AddrInfo{ID: "c"}, observeOnly: true, dynamic: true},
		},
	}
	go func() {
		time.Sleep(10 * time.Millisecond)
		n.noteWant("c", leaf.Cid(), "Block")
	}()
	out := make(chan batchReply, 1)
	send := func(ctx context.Context, s *source, ids []cid.Cid, q chan<- batchReply) {
		if s.addr.ID == "c" {
			q <- batchReply{leaf.Cid(), BlockResult{leaf, "c"}, nil}
			return
		}
		<-ctx.Done()
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	started := time.Now()
	n.batch(ctx, []cid.Cid{leaf.Cid()}, "a", 180*time.Millisecond, send, out)
	x := <-out
	if x.err != nil || x.r.ID != "c" || x.r.Block != leaf {
		t.Fatal(x)
	}
	elapsed := time.Since(started)
	if elapsed < dynamicProviderStartDelay {
		t.Fatal("dynamic leaf provider joined before the delayed hedge", elapsed)
	}
	if elapsed > 320*time.Millisecond {
		t.Fatal("dynamic leaf provider missed the rescue window", elapsed)
	}
	if got := n.sources["c"].activations.Load(); got != 1 {
		t.Fatal("dynamic leaf activation not counted", got)
	}
}

func TestBatchDynamicRequestsOnlyExactWantedLeaves(t *testing.T) {
	missing := dag.NewRawNode([]byte("missing-leaf"))
	wanted := dag.NewRawNode([]byte("wanted-leaf"))
	n := &Network{
		wantFeed: true,
		sources: map[peer.ID]*source{
			"a": {addr: peer.AddrInfo{ID: "a"}},
			"c": {addr: peer.AddrInfo{ID: "c"}, observeOnly: true, dynamic: true},
		},
	}
	n.noteWant("c", wanted.Cid(), "Block")
	out := make(chan batchReply, 2)
	asked := make(chan []cid.Cid, 1)
	send := func(ctx context.Context, s *source, ids []cid.Cid, q chan<- batchReply) {
		if s.addr.ID == "c" {
			asked <- append([]cid.Cid(nil), ids...)
			q <- batchReply{wanted.Cid(), BlockResult{wanted, "c"}, nil}
			return
		}
		for _, id := range ids {
			q <- batchReply{id, BlockResult{nil, "a"}, nil}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	n.batch(ctx, []cid.Cid{missing.Cid(), wanted.Cid()}, "a", 20*time.Millisecond, send, out)
	if ids := <-asked; len(ids) != 1 || !ids[0].Equals(wanted.Cid()) {
		t.Fatal("dynamic batch included non-exact leaves", ids)
	}
	seenWanted := false
	for range 2 {
		x := <-out
		if x.c.Equals(wanted.Cid()) {
			seenWanted = x.err == nil && x.r.Block == wanted
		}
	}
	if !seenWanted {
		t.Fatal("exact wanted leaf was not retrieved")
	}
}

func TestSlidingWindowReplacesCompletedWants(t *testing.T) {
	var parts [][]byte
	for i := range 19 {
		parts = append(parts, bytes.Repeat([]byte{byte(i)}, 256<<10))
	}
	root, h := fixtureDAG(t, parts...)
	links := root.Links()
	if len(links) != 19 {
		t.Fatal(len(links))
	}
	for i, link := range links {
		if i == 0 || i == 8 {
			h.delay[link.Cid] = 200 * time.Millisecond
		} else {
			h.delay[link.Cid] = 20 * time.Millisecond
		}
	}
	n := &Network{h: h, sources: map[peer.ID]*source{"one": h.s}}
	t.Setenv("ENABLE_DAG_BATCH", "0")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	started := time.Now()
	if _, _, err := n.fetch(ctx, root.Cid(), 8<<20, false, func(blocks.Block) error { return nil }); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	t.Log("elapsed", elapsed)
	h.mu.Lock()
	maxActive := h.maxActive
	h.mu.Unlock()
	if maxActive != 8 {
		t.Fatal("max concurrent wants", maxActive)
	}
	if elapsed > 300*time.Millisecond {
		t.Fatal("sliding window kept wave boundary", elapsed)
	}
}

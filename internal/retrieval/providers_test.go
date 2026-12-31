package retrieval

import (
	"context"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/peer"
	"sync/atomic"
)

func testProviders() *Network {
	n := &Network{adaptive: true, sources: map[peer.ID]*source{}}
	for _, id := range []peer.ID{"a", "b", "c"} {
		n.sources[id] = &source{addr: peer.AddrInfo{ID: id}}
	}
	return n
}

func TestProviderRanking(t *testing.T) {
	n := testProviders()
	n.sources["c"].health.record(10*time.Millisecond, true)
	n.sources["a"].health.record(time.Millisecond, false)
	if n.ranked("")[0].addr.ID != "c" || n.ranked("a")[0].addr.ID != "a" {
		t.Fatal("wrong order")
	}
	b := dag.NewRawNode([]byte("valid"))
	var tail atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, e := n.raceProviders(ctx, b.Cid(), time.Hour, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		if s.addr.ID == "a" {
			tail.Add(1)
		}
		if s.addr.ID == "c" {
			return b
		}
		<-ctx.Done()
		return nil
	})
	if e != nil || r.ID != "c" || tail.Load() != 0 {
		t.Fatal(e, r.ID)
	}
}

func TestOpenObservedSeparatesObservationPeers(t *testing.T) {
	wn6 := "12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ"
	waa := "12D3KooWAAb84uEDvfqdspVXMYhtH1TPuZxtrVp9rAJLZ2arUMj1"
	wpt := "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx"
	addr := func(id string) string { return "/ip4/127.0.0.1/tcp/1/p2p/" + id }
	n, err := OpenObserved([]string{addr(wn6)}, []string{addr(waa)}, []string{addr(wpt)})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	waaID, err := peer.Decode(waa)
	if err != nil {
		t.Fatal(err)
	}
	wn6ID, err := peer.Decode(wn6)
	if err != nil {
		t.Fatal(err)
	}
	wptID, err := peer.Decode(wpt)
	if err != nil {
		t.Fatal(err)
	}
	if !n.sources[waaID].observeOnly || n.sources[waaID].dynamic || n.sources[wn6ID].observeOnly {
		t.Fatal("observation roles wrong")
	}
	if !n.sources[wptID].observeOnly || !n.sources[wptID].dynamic {
		t.Fatal("dynamic observation role wrong")
	}
	if len(n.ranked("")) != 1 {
		t.Fatal("observation-only peer joined race set")
	}
	stats := n.PeerStats()
	bw, ok := stats["bandwidth"].(map[string]any)
	if !ok || bw["total_in"] != int64(0) || bw["bitswap_out"] != int64(0) {
		t.Fatalf("bandwidth stats missing or wrong: %#v", stats["bandwidth"])
	}
}

func TestOpenObservedMergesDynamicAddressUpdate(t *testing.T) {
	wpt := "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx"
	wn6 := "12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ"
	n, err := OpenObserved([]string{"/ip4/127.0.0.1/tcp/1/p2p/" + wn6},
		[]string{"/ip4/127.0.0.1/tcp/1/p2p/" + wpt},
		[]string{"/ip4/127.0.0.1/tcp/2/p2p/" + wpt},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	id, err := peer.Decode(wpt)
	if err != nil {
		t.Fatal(err)
	}
	got := n.sources[id]
	if got == nil || !got.dynamic {
		t.Fatal("duplicate dynamic peer did not keep dynamic role")
	}
	if len(got.addr.Addrs) != 2 {
		t.Fatal("duplicate dynamic peer did not merge addresses", got.addr.Addrs)
	}
}

func TestObserveOnlyPeerDoesNotRace(t *testing.T) {
	n := testProviders()
	n.sources["c"].observeOnly = true
	peers := n.ranked("")
	if len(peers) != 2 {
		t.Fatal("observe-only peer joined race")
	}
	for _, s := range peers {
		if s.addr.ID == "c" {
			t.Fatal("observe-only peer joined race")
		}
	}
}

func TestBitswapDeliversCIDv1BlockToCIDv0Waiter(t *testing.T) {
	body := []byte("legacy inline image")
	root := dag.NodeWithData(unixfs.FilePBData(body, uint64(len(body))))
	prefix := root.Cid().Prefix()
	prefix.Version = 1
	v1, err := prefix.Sum(root.RawData())
	if err != nil {
		t.Fatal(err)
	}
	v1Block, err := blocks.NewBlockWithCid(root.RawData(), v1)
	if err != nil {
		t.Fatal(err)
	}
	src := &source{waiting: make(map[cid.Cid]map[chan blocks.Block]*TransferStats)}
	ch := make(chan blocks.Block, 1)
	src.waiting[root.Cid()] = map[chan blocks.Block]*TransferStats{ch: transferStatsFrom(context.Background())}
	src.deliver(v1Block.Cid(), v1Block)
	select {
	case got := <-ch:
		if !got.Cid().Equals(v1) {
			t.Fatal(got.Cid(), v1)
		}
	default:
		t.Fatal("v1 response was not delivered to v0 waiter")
	}
}

func TestProviderNormalizesEquivalentCIDv1BlockForCIDv0Want(t *testing.T) {
	n := testProviders()
	body := []byte("legacy inline image")
	root := dag.NodeWithData(unixfs.FilePBData(body, uint64(len(body))))
	prefix := root.Cid().Prefix()
	prefix.Version = 1
	v1, err := prefix.Sum(root.RawData())
	if err != nil {
		t.Fatal(err)
	}
	v1Block, err := blocks.NewBlockWithCid(root.RawData(), v1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := n.raceProviders(ctx, root.Cid(), time.Hour, func(context.Context, *source, cid.Cid) blocks.Block {
		return v1Block
	})
	if err != nil {
		t.Fatal(err)
	}
	if !r.Block.Cid().Equals(root.Cid()) || string(r.Block.RawData()) != string(root.RawData()) {
		t.Fatalf("got %s want %s", r.Block.Cid(), root.Cid())
	}
}

func TestProviderHedge(t *testing.T) {
	for _, mode := range []string{"miss", "timer", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			n := testProviders()
			n.adaptive = mode != "disabled"
			b := dag.NewRawNode([]byte("correct"))
			wait := time.Hour
			if mode == "timer" {
				wait = 5 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			r, e := n.raceProviders(ctx, b.Cid(), wait, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
				if s.addr.ID == "c" {
					return b
				}
				if mode == "miss" {
					return dag.NewRawNode([]byte("incorrect"))
				}
				<-ctx.Done()
				return nil
			})
			if e != nil || r.ID != "c" {
				t.Fatal("backup failed", e)
			}
		})
	}
}

func TestDynamicProviderRequiresFreshExactWant(t *testing.T) {
	n := testProviders()
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic"))

	if len(n.ranked("", b.Cid())) != 2 {
		t.Fatal("dynamic peer joined without exact want")
	}
	n.noteWant("c", b.Cid(), "Block")
	peers := n.ranked("", b.Cid())
	if len(peers) != 3 || peers[0].addr.ID != "c" {
		t.Fatalf("dynamic peer not activated first: %#v", peers)
	}

	key := peer.ID("c").String() + "\x00" + b.Cid().String()
	n.wantMu.Lock()
	n.wantLatest[key] = time.Now().Add(-dynamicProviderWindow - time.Second)
	n.wantMu.Unlock()
	if got := n.ranked("", b.Cid()); len(got) != 2 {
		t.Fatalf("stale exact want still activated dynamic peer: %d", len(got))
	}
}

func TestDynamicProviderRepeatedWantRefreshesEligibility(t *testing.T) {
	n := testProviders()
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-repeat"))
	key := peer.ID("c").String() + "\x00" + b.Cid().String()

	n.noteWant("c", b.Cid(), "Block")
	n.wantMu.Lock()
	n.wantLatest[key] = time.Now().Add(-2 * dynamicProviderWindow)
	n.wantSeen[key] = time.Now().Add(-time.Second)
	n.wantMu.Unlock()
	n.noteWant("c", b.Cid(), "Block")
	if !n.wantActive("c", b.Cid(), time.Now()) {
		t.Fatal("repeated exact want did not renew dynamic eligibility")
	}
	if n.wantFiltered.Load() != 1 {
		t.Fatal("repeated exact want should still be deduped for intake", n.wantFiltered.Load())
	}
}

func TestDynamicProviderDoesNotLaunchAfterWantExpires(t *testing.T) {
	n := testProviders()
	n.adaptive = false
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-expired"))
	n.noteWant("c", b.Cid(), "Block")
	key := peer.ID("c").String() + "\x00" + b.Cid().String()
	n.wantMu.Lock()
	n.wantLatest[key] = time.Now().Add(-950 * time.Millisecond)
	n.wantMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_, _ = n.raceProviders(ctx, b.Cid(), time.Hour, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		if s.addr.ID == "a" {
			time.Sleep(260 * time.Millisecond)
			return dag.NewRawNode([]byte("incorrect"))
		}
		<-ctx.Done()
		return nil
	})
	if got := n.sources["c"].activations.Load(); got != 0 {
		t.Fatal("expired exact want activated dynamic provider", got)
	}
}

func TestDynamicProviderRescuesWhenAdaptiveRaceDisabled(t *testing.T) {
	n := testProviders()
	n.adaptive = false
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-no-adaptive"))

	go func() {
		time.Sleep(15 * time.Millisecond)
		n.noteWant("c", b.Cid(), "Block")
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, e := n.raceProviders(ctx, b.Cid(), 10*time.Millisecond, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		if s.addr.ID == "c" {
			return b
		}
		return dag.NewRawNode([]byte("incorrect"))
	})
	if e != nil || r.ID != "c" {
		t.Fatal("dynamic provider did not rescue with adaptive race disabled", e, r.ID)
	}
}

func TestPureObservePeerNeverJoinsRace(t *testing.T) {
	n := testProviders()
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	b := dag.NewRawNode([]byte("observe"))
	n.noteWant("c", b.Cid(), "Block")
	if len(n.ranked("", b.Cid())) != 2 {
		t.Fatal("pure observation peer joined outbound race")
	}
}

func TestDynamicProviderStartsWithExactWant(t *testing.T) {
	n := testProviders()
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-valid"))
	n.noteWant("c", b.Cid(), "Block")

	started := map[peer.ID]*atomic.Int32{"a": {}, "b": {}, "c": {}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	startedAt := time.Now()
	r, e := n.raceProviders(ctx, b.Cid(), 20*time.Millisecond, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		started[s.addr.ID].Add(1)
		if s.addr.ID == "c" {
			return b
		}
		<-ctx.Done()
		return nil
	})
	if e != nil || r.ID != "c" {
		t.Fatal("dynamic provider did not win", e, r.ID)
	}
	if started["c"].Load() == 0 {
		t.Fatal("dynamic provider was not started")
	}
	if elapsed := time.Since(startedAt); elapsed < 200*time.Millisecond {
		t.Fatal("dynamic provider joined before the delayed hedge", elapsed)
	}
	if n.sources["c"].activations.Load() != 1 {
		t.Fatal("dynamic activation not counted")
	}
}

func TestDynamicProviderCanJoinAtHedge(t *testing.T) {
	n := testProviders()
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-hedge"))

	go func() {
		time.Sleep(5 * time.Millisecond)
		n.noteWant("c", b.Cid(), "Block")
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, e := n.raceProviders(ctx, b.Cid(), 20*time.Millisecond, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		if s.addr.ID == "c" {
			return b
		}
		<-ctx.Done()
		return nil
	})
	if e != nil || r.ID != "c" {
		t.Fatal("dynamic provider did not join at hedge", e, r.ID)
	}
	if n.sources["c"].activations.Load() != 1 {
		t.Fatal("hedge dynamic activation not counted")
	}
}

func TestDynamicProviderCanRescueAfterRegularMisses(t *testing.T) {
	n := testProviders()
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-late-rescue"))

	go func() {
		time.Sleep(15 * time.Millisecond)
		n.noteWant("c", b.Cid(), "Block")
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := time.Now()
	r, e := n.raceProviders(ctx, b.Cid(), 10*time.Millisecond, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		if s.addr.ID == "c" {
			return b
		}
		return dag.NewRawNode([]byte("incorrect"))
	})
	if e != nil || r.ID != "c" {
		t.Fatal("dynamic provider did not rescue after regular misses", e, r.ID)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatal("rescue took too long", elapsed)
	}
}

func TestDynamicProviderRescueRequiresWantFeed(t *testing.T) {
	n := testProviders()
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-disabled"))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := time.Now()
	_, e := n.raceProviders(ctx, b.Cid(), 10*time.Millisecond, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		return dag.NewRawNode([]byte("incorrect"))
	})
	if e != ErrNoBlock {
		t.Fatal("expected no block", e)
	}
	if elapsed := time.Since(started); elapsed >= dynamicProviderRescueDelay {
		t.Fatal("disabled wantfeed still waited for dynamic rescue", elapsed)
	}
}

func TestDynamicProviderActivatesAtRescueBoundary(t *testing.T) {
	n := testProviders()
	n.wantFeed = true
	n.sources["c"].observeOnly = true
	n.sources["c"].dynamic = true
	b := dag.NewRawNode([]byte("dynamic-rescue-boundary"))

	go func() {
		time.Sleep(280 * time.Millisecond)
		n.noteWant("c", b.Cid(), "Block")
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, e := n.raceProviders(ctx, b.Cid(), 40*time.Millisecond, func(ctx context.Context, s *source, c cid.Cid) blocks.Block {
		if s.addr.ID == "c" {
			return b
		}
		return dag.NewRawNode([]byte("incorrect"))
	})
	if e != nil || r.ID != "c" {
		t.Fatal("dynamic provider did not activate at rescue boundary", e, r.ID)
	}
}

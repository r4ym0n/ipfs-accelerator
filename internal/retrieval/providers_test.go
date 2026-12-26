package retrieval

import (
	"context"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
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
	addr := func(id string) string { return "/ip4/127.0.0.1/tcp/1/p2p/" + id }
	n, err := OpenObserved([]string{addr(wn6)}, []string{addr(waa)})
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
	if !n.sources[waaID].observeOnly || n.sources[wn6ID].observeOnly {
		t.Fatal("observation roles wrong")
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

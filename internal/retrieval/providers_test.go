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

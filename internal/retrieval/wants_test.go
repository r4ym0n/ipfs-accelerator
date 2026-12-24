package retrieval

import (
	"context"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestWantSignalQueue(t *testing.T) {
	c := dag.NewRawNode([]byte("wanted")).Cid()
	n := &Network{wantFeed: true, sources: map[peer.ID]*source{
		"a": {addr: peer.AddrInfo{ID: "a"}}, "b": {addr: peer.AddrInfo{ID: "b"}},
	}}
	n.noteWant("a", c, "Block")
	n.noteWant("a", c, "Block")
	n.noteWant("b", c, "Have")
	if n.WantFiltered() != 1 {
		t.Fatal("repeat want was not filtered")
	}
	rows := n.DrainWants(10)
	if len(rows) != 2 || rows[0].Peer != peer.ID("a").String() || rows[1].Peer != peer.ID("b").String() || rows[0].CID != c.String() {
		t.Fatalf("bad rows %#v", rows)
	}
	if rows[0].WantType != "Block" || rows[1].WantType != "Have" || rows[0].ObservedMS == 0 {
		t.Fatalf("bad metadata %#v", rows)
	}
	if n.sources["a"].wants.Load() != 2 || n.sources["b"].wants.Load() != 1 {
		t.Fatal("peer want counters wrong")
	}
	if n.DrainWants(10) != nil {
		t.Fatal("queue not drained")
	}
}

func TestWaitWants(t *testing.T) {
	c := dag.NewRawNode([]byte("later")).Cid()
	n := &Network{wantFeed: true, sources: map[peer.ID]*source{"a": {addr: peer.AddrInfo{ID: "a"}}}}
	go func() {
		time.Sleep(5 * time.Millisecond)
		n.noteWant("a", c, "Have")
	}()
	rows := n.WaitWants(context.Background(), time.Second, 4)
	if len(rows) != 1 || rows[0].CID != c.String() {
		t.Fatalf("bad wait rows %#v", rows)
	}
}

func TestWantFeedDisabled(t *testing.T) {
	c := dag.NewRawNode([]byte("ignored")).Cid()
	n := &Network{sources: map[peer.ID]*source{"a": {addr: peer.AddrInfo{ID: "a"}}}}
	n.noteWant("a", c, "Block")
	if rows := n.DrainWants(1); len(rows) != 0 || n.WantFeedEnabled() {
		t.Fatal("disabled feed recorded wants")
	}
}

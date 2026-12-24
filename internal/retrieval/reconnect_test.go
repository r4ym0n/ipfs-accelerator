package retrieval

import (
	"context"
	"github.com/libp2p/go-libp2p/core/network"
	ma "github.com/multiformats/go-multiaddr"
	"testing"
	"time"
)

func TestRejoinLocalProvider(t *testing.T) {
	// Never dial the placeholder. Only the loopback test target is maintained.
	server, e := Open([]string{"/ip4/127.0.0.1/tcp/1/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4"})
	if e != nil {
		t.Fatal(e)
	}
	defer server.Close()
	if e := server.h.Network().Listen(ma.StringCast("/ip4/127.0.0.1/tcp/0")); e != nil {
		t.Fatal(e)
	}
	id := server.h.ID()
	n, e := Open([]string{server.h.Network().ListenAddresses()[0].String() + "/p2p/" + id.String()})
	if e != nil {
		t.Fatal(e)
	}
	defer n.Close()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	n.MaintainPeers(ctx)
	wait := func(min uint64) {
		start := time.Now()
		for time.Since(start) < 22*time.Second {
			if n.sources[id].attempts.Load() >= min && n.h.Network().Connectedness(id) == network.Connected {
				t.Logf("dial %d after %s", min, time.Since(start))
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("peer did not reconnect")
	}
	wait(1)
	if e := n.h.Network().ClosePeer(id); e != nil {
		t.Fatal(e)
	}
	wait(2)
}

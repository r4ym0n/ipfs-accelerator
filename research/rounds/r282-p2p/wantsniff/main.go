// wantsniff passively observes inbound Bitswap wantlists on the public IPFS
// network. It never serves blocks and never initiates fetches: it only logs
// what peers ask of it, so later rounds can correlate want sightings with
// chain events and test whether image CIDs appear as wants before T0.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"crypto/rand"
	"sync"
	"time"

	cid "github.com/ipfs/go-cid"
	pb "github.com/ipfs/boxo/bitswap/message/pb"
	msgio "github.com/libp2p/go-msgio"
	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/multiformats/go-multihash"
	"google.golang.org/protobuf/proto"
)

type row struct {
	Type      string `json:"type"`
	TimeMs    int64  `json:"time_ms"`
	Peer      string `json:"peer"`
	CID       string `json:"cid"`
	MH        string `json:"mh"`
	WantType  string `json:"want_type"`
	Priority  int32  `json:"priority"`
	Cancel    bool   `json:"cancel,omitempty"`
	Proto     string `json:"proto"`
}

var (
	outMu sync.Mutex
	out   = json.NewEncoder(os.Stdout)
)

func emit(r row) {
	r.TimeMs = time.Now().UnixMilli()
	outMu.Lock()
	out.Encode(r)
	outMu.Unlock()
}

func handleStream(s network.Stream) {
	defer s.Close()
	pid := s.Conn().RemotePeer().String()
	protoID := string(s.Protocol())
	s.SetReadDeadline(time.Now().Add(10 * time.Minute))
	rdr := msgio.NewVarintReaderSize(s, 1<<20)
	for {
		buf, err := rdr.ReadMsg()
		if err != nil {
			return
		}
		var m pb.Message
		if err := proto.Unmarshal(buf, &m); err != nil {
			continue
		}
		if wl := m.GetWantlist(); wl != nil {
			for _, e := range wl.GetEntries() {
				b := e.GetBlock()
				var cstr, mhstr string
				if c, err := cid.Cast(b); err == nil {
					cstr = c.String()
					mhstr = c.Hash().HexString()
				} else {
					mhstr = multihash.Multihash(b).HexString()
				}
				wt := "block"
				if e.GetWantType() == pb.Message_Wantlist_Have {
					wt = "have"
				}
				emit(row{
					Type:     "want",
					Peer:     pid,
					CID:      cstr,
					MH:       mhstr,
					WantType: wt,
					Priority: e.GetPriority(),
					Cancel:   e.GetCancel(),
					Proto:    protoID,
				})
			}
		}
	}
}

func main() {
	logging.SetLogLevel("*", "warn")
	ctx := context.Background()

	port := os.Getenv("SNIFF_PORT")
	if port == "" {
		port = "4101"
	}
	host, err := libp2p.New(
		libp2p.ListenAddrStrings(
			"/ip4/0.0.0.0/tcp/"+port,
			"/ip4/0.0.0.0/udp/"+port+"/quic-v1",
		),
	)
	if err != nil {
		panic(err)
	}

	for _, id := range []protocol.ID{
		"/ipfs/bitswap/1.2.0",
		"/ipfs/bitswap/1.1.0",
		"/ipfs/bitswap/1.0.0",
		"/ipfs/bitswap",
	} {
		host.SetStreamHandler(id, handleStream)
	}

	kad, err := dht.New(host,
		dht.Mode(dht.ModeServer),
		dht.BootstrapPeers(dht.GetDefaultBootstrapPeerAddrInfos()...),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dht:", err)
	} else {
		go kad.Bootstrap(ctx)
	}

	fmt.Fprintln(os.Stderr, "peer id:", host.ID())
	for _, a := range host.Addrs() {
		fmt.Fprintln(os.Stderr, "listen:", a.String()+"/p2p/"+host.ID().String())
	}

	// periodical status
	go func() {
		for {
			time.Sleep(60 * time.Second)
			fmt.Fprintf(os.Stderr, "status peers=%d\n", len(host.Network().Peers()))
		}
	}()

	// connect-maintainer: keep outbound sessions to routing table peers,
	// and steadily widen the mesh via random DHT walks. Each connected
	// peer is a vantage point for its want broadcasts.
	go func() {
		for {
			time.Sleep(30 * time.Second)
			if kad == nil {
				continue
			}
			for _, p := range kad.RoutingTable().ListPeers() {
				if host.Network().Connectedness(p) != network.Connected {
					ctx2, cancel := context.WithTimeout(ctx, 8*time.Second)
					_ = host.Connect(ctx2, peer.AddrInfo{ID: p})
					cancel()
				}
			}
			// random-walk peer discovery to grow the connection set
			if len(host.Network().Peers()) < 900 {
				for i := 0; i < 4; i++ {
					var randID [34]byte
					_, _ = rand.Read(randID[:])
					mh, _ := multihash.Sum(randID[:], multihash.SHA2_256, -1)
					pid := peer.ID(mh)
					ctx2, cancel := context.WithTimeout(ctx, 10*time.Second)
					if pi, err := kad.FindPeer(ctx2, pid); err == nil {
						_ = host.Connect(ctx2, pi)
					}
					cancel()
				}
			}
		}
	}()

	select {}
}

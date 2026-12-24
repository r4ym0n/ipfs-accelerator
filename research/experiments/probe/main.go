package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	msg "github.com/ipfs/boxo/bitswap/message"
	"github.com/ipfs/boxo/bitswap/message/pb"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"os"
	"strings"
	"time"
)

const proto = "/ipfs/bitswap/1.2.0"

func main() {
	p, _ := pem.Decode([]byte(os.Getenv("LAB_RSA")))
	os.Unsetenv("LAB_RSA")
	if p == nil {
		panic("missing openssl identity")
	}
	key, err := crypto.UnmarshalRsaPrivateKey(p.Bytes)
	if err != nil {
		panic(err)
	}
	h, err := libp2p.New(libp2p.Identity(key), libp2p.NoListenAddrs, libp2p.DisableRelay())
	if err != nil {
		panic(err)
	}
	defer h.Close()
	if len(os.Args) == 2 && os.Args[1] == "passive" {
		passive(h)
		return
	}
	if len(os.Args) == 2 && (os.Args[1] == "gateway" || os.Args[1] == "publish") {
		loopNode(h, os.Args[1] == "gateway")
		return
	}
	if len(os.Args) == 2 && (os.Args[1] == "recv" || os.Args[1] == "send") {
		push(h, os.Args[1] == "recv")
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "dht" {
		discover(h, os.Args[2:])
		return
	}
	addr := "/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4"
	if len(os.Args) == 3 && os.Args[1] == "stdin" && os.Args[2] == "dhtpeer" {
		addr = "/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ"
	}
	if len(os.Args) == 3 && os.Args[1] == "stdin" {
		const fb = "/p2p/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH"
		switch os.Args[2] {
		case "filebase":
			addr = "/dns4/bitswap.filebase.io/tcp/443/wss" + fb
		case "filebase-tcp":
			addr = "/dns4/bitswap.filebase.io/tcp/4001" + fb
		case "filebase-quic":
			addr = "/dns4/bitswap.filebase.io/udp/4001/quic-v1" + fb
		}
	}
	target, err := peer.AddrInfoFromString(addr)
	if err != nil {
		panic(err)
	}
	replies := make(chan msg.BitSwapMessage, 8)
	h.SetStreamHandler(proto, func(s network.Stream) {
		defer s.Close()
		if s.Conn().RemotePeer() != target.ID {
			return
		}
		for {
			m, _, e := msg.FromNet(s)
			if e != nil {
				return
			}
			select {
			case replies <- m:
			default:
				return
			}
		}
	})
	stream := len(os.Args) >= 2 && os.Args[1] == "stdin"
	reader := bufio.NewScanner(os.Stdin)
	for i := 0; ; i++ {
		var arg string
		if stream {
			if !reader.Scan() {
				break
			}
			arg = reader.Text()
		} else {
			if i+1 >= len(os.Args) {
				break
			}
			arg = os.Args[i+1]
		}
		if stream && strings.HasPrefix(arg, "hints ") {
			hints(h, target, replies, strings.Fields(arg)[1:])
			continue
		}
		if stream && strings.HasPrefix(arg, "batch ") {
			batch(h, target, replies, strings.Fields(arg)[1:])
			continue
		}
		c, e := cid.Decode(arg)
		if e != nil {
			fmt.Println("invalid")
			continue
		}
		if !stream && i%2 == 0 {
			h.Network().ClosePeer(target.ID)
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		fmt.Print(arg, " warm=", len(h.Network().ConnsToPeer(target.ID)) > 0)
		e = h.Connect(ctx, *target)
		fmt.Print(" dial_ms=", time.Since(start).Milliseconds())
		if e != nil {
			fmt.Println(" connect")
			cancel()
			continue
		}
		s, e := h.NewStream(ctx, target.ID, proto)
		if e != nil {
			fmt.Println(" stream")
			cancel()
			continue
		}
		s.SetWriteDeadline(start.Add(10 * time.Second))
		m := msg.New(false)
		m.AddEntry(c, 1, pb.Message_Wantlist_Block, true)
		e = m.ToNetV1(s)
		s.CloseWrite()
		if e != nil {
			fmt.Println(e)
			cancel()
			continue
		}
		result := "timeout"
	wait:
		for {
			select {
			case r := <-replies:
				for _, b := range r.Blocks() {
					hash, err := c.Prefix().Sum(b.RawData())
					if err == nil && hash.Equals(c) {
						result = fmt.Sprintf("verified_block=%d", len(b.RawData()))
						if stream {
							result += " data=" + base64.StdEncoding.EncodeToString(b.RawData())
						}
						break wait
					}
				}
				for _, d := range r.DontHaves() {
					if d.Equals(c) {
						result = "DONT_HAVE"
						break wait
					}
				}
			case <-ctx.Done():
				break wait
			}
		}
		fmt.Println(" total_ms=", time.Since(start).Milliseconds(), result)
		s.Close()
		cancel()
	}
}

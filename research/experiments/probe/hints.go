package main

import (
	"context"
	"encoding/json"
	msg "github.com/ipfs/boxo/bitswap/message"
	"github.com/ipfs/boxo/bitswap/message/pb"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"os"
	"time"
)

// Check if a provider returns small blocks inline for WANT_HAVE.
func hints(h host.Host, target *peer.AddrInfo, replies <-chan msg.BitSwapMessage, keys []string) {
	results := map[string]string{}
	defer func() { json.NewEncoder(os.Stdout).Encode(results) }()
	if len(keys) == 0 || len(keys) > 16 {
		return
	}
	pending := map[cid.Cid]bool{}
	m := msg.New(false)
	for _, k := range keys {
		c, e := cid.Decode(k)
		if e != nil || c.Type() != cid.Raw || c.Prefix().MhType != 0x12 || c.Prefix().MhLength != 32 {
			return
		}
		pending[c] = true
		m.AddEntry(c, 1, pb.Message_Wantlist_Have, true)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if h.Connect(ctx, *target) != nil {
		return
	}
	s, e := h.NewStream(ctx, target.ID, proto)
	if e != nil {
		return
	}
	defer s.Close()
	s.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if m.ToNetV1(s) != nil {
		return
	}
	s.CloseWrite()
	mark := func(c cid.Cid, kind string) {
		if pending[c] {
			results[c.String()] = kind
			delete(pending, c)
		}
	}
	for len(pending) > 0 {
		select {
		case <-ctx.Done():
			return
		case r := <-replies:
			for _, b := range r.Blocks() {
				c := b.Cid()
				hash, e := c.Prefix().Sum(b.RawData())
				if e == nil && hash.Equals(c) {
					mark(c, "block")
				}
			}
			for _, c := range r.Haves() {
				mark(c, "have")
			}
			for _, c := range r.DontHaves() {
				mark(c, "missing")
			}
		}
	}
}

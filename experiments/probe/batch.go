package main

import (
	"context"
	"encoding/json"
	"os"
	"time"

	msg "github.com/ipfs/boxo/bitswap/message"
	"github.com/ipfs/boxo/bitswap/message/pb"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Request up to eight distinct blocks in one WANT list. Return only complete, verified sets.
func batch(h host.Host, target *peer.AddrInfo, replies <-chan msg.BitSwapMessage, keys []string) {
	var result map[string][]byte
	defer func() { json.NewEncoder(os.Stdout).Encode(result) }()
	if len(keys) < 1 || len(keys) > 8 {
		return
	}
	pending := map[cid.Cid]string{}
	m := msg.New(false)
	for _, k := range keys {
		c, e := cid.Decode(k)
		if e != nil || c.Prefix().MhType != 0x12 || c.Prefix().MhLength != 32 {
			return
		}
		pending[c] = k
		m.AddEntry(c, 1, pb.Message_Wantlist_Block, true)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	if h.Connect(ctx, *target) != nil {
		return
	}
	s, e := h.NewStream(ctx, target.ID, proto)
	if e != nil {
		return
	}
	defer s.Close()
	s.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if m.ToNetV1(s) != nil {
		return
	}
	s.CloseWrite()
	data := map[string][]byte{}
	remaining := 4 << 20
	for len(pending) > 0 {
		select {
		case <-ctx.Done():
			return
		case r := <-replies:
			for _, b := range r.Blocks() {
				c := b.Cid()
				k, ok := pending[c]
				if !ok {
					continue
				}
				raw := b.RawData()
				remaining -= len(raw)
				if remaining < 0 {
					return
				}
				hash, e := c.Prefix().Sum(raw)
				if e != nil || !hash.Equals(c) {
					return
				}
				data[k] = raw
				delete(pending, c)
			}
			for _, d := range r.DontHaves() {
				if _, ok := pending[d]; ok {
					return
				}
			}
		}
	}
	result = data
}

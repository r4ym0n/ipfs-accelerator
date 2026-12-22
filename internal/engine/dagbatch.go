package engine

import (
	"context"
	msg "github.com/ipfs/boxo/bitswap/message"
	"github.com/ipfs/boxo/bitswap/message/pb"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/peer"
	"sort"
	"time"
)

type batchReply struct {
	c   cid.Cid
	r   result
	err error
}
type sendBatch func(context.Context, *source, []cid.Cid, chan<- batchReply)

// One request stream per peer. Responses arrive independently on inbound streams.
func (n *Network) requestBatch(ctx context.Context, s *source, ids []cid.Cid, out chan<- batchReply) {
	chans := make([]chan blocks.Block, len(ids))
	m := msg.New(false)
	s.mu.Lock()
	for i, c := range ids {
		ch := make(chan blocks.Block, 1)
		chans[i] = ch
		if s.waiting[c] == nil {
			s.waiting[c] = make(map[chan blocks.Block]bool)
		}
		s.waiting[c][ch] = true
		m.AddEntry(c, 1, pb.Message_Wantlist_Block, true)
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for i, c := range ids {
			delete(s.waiting[c], chans[i])
			if len(s.waiting[c]) == 0 {
				delete(s.waiting, c)
			}
		}
	}()
	sent := false
	if n.h.Connect(ctx, s.addr) == nil {
		if st, e := n.h.NewStream(ctx, s.addr.ID, protocolID); e == nil {
			if d, ok := ctx.Deadline(); ok {
				st.SetWriteDeadline(d)
			}
			stop := context.AfterFunc(ctx, func() { st.Reset() })
			sent = m.ToNetV1(st) == nil
			if sent {
				st.CloseWrite()
			}
			defer st.Close()
			defer stop()
		}
	}
	done := make(chan struct{}, len(ids))
	for i, c := range ids {
		go func() {
			defer func() { done <- struct{}{} }()
			var b blocks.Block
			if sent {
				select {
				case <-ctx.Done():
					return
				case b = <-chans[i]:
				}
			}
			select {
			case out <- batchReply{c, result{b, s.addr.ID}, nil}:
			case <-ctx.Done():
			}
		}()
	}
	for range ids {
		<-done
	}
}

// Prefer the peer that served this root. Hedge only unresolved CIDs.
// A DONT_HAVE completes one request, never the entire wantlist.
func (n *Network) batch(ctx context.Context, ids []cid.Cid, primary peer.ID, wait time.Duration, send sendBatch, out chan<- batchReply) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pending := make(map[cid.Cid]bool)
	for _, c := range ids {
		pending[c] = true
	}
	replies := make(chan batchReply, len(ids)*len(n.sources))
	var peers []*source
	for _, s := range n.sources {
		peers = append(peers, s)
	}
	// Snapshot counters before sorting, since concurrent flights update them.
	score := map[*source]float64{}
	for _, s := range peers {
		w := float64(s.wins.Load())
		score[s] = (w + 1) / (w + float64(s.misses.Load()) + 2)
	}
	sort.Slice(peers, func(i, j int) bool {
		a, b := peers[i], peers[j]
		if a.addr.ID == primary || b.addr.ID == primary {
			return a.addr.ID == primary && b.addr.ID != primary
		}
		return score[a] > score[b]
	})
	active := 0
	launch := func() {
		var todo []cid.Cid
		for _, c := range ids {
			if pending[c] {
				todo = append(todo, c)
			}
		}
		active += len(todo)
		go send(ctx, peers[0], todo, replies)
		peers = peers[1:]
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for len(pending) > 0 {
		if ctx.Err() != nil {
			break
		}
		if active == 0 {
			if len(peers) == 0 {
				break
			}
			launch()
			timer.Reset(wait)
		}
		select {
		case <-ctx.Done():
		case <-timer.C:
			if len(peers) > 0 {
				launch()
				timer.Reset(wait)
			}
		case x := <-replies:
			active--
			b := x.r.block
			if !pending[x.c] || b == nil || !b.Cid().Equals(x.c) || len(b.RawData()) > maxBytes {
				continue
			}
			got, e := x.c.Prefix().Sum(b.RawData())
			if e != nil || !got.Equals(x.c) {
				continue
			}
			n.sources[x.r.id].wins.Add(1)
			delete(pending, x.c)
			out <- x
		}
	}
	err := ctx.Err()
	if err == nil {
		err = errNoBlock
	}
	for c := range pending {
		out <- batchReply{c: c, err: err}
	}
}

package retrieval

import (
	"context"
	msg "github.com/ipfs/boxo/bitswap/message"
	"github.com/ipfs/boxo/bitswap/message/pb"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/peer"

	"time"
)

type batchReply struct {
	c   cid.Cid
	r   BlockResult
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
			s.waiting[c] = make(map[chan blocks.Block]*TransferStats)
		}
		s.waiting[c][ch] = transferStatsFrom(ctx)
		m.AddEntry(c, 1, pb.Message_Wantlist_Block, true)
	}
	s.mu.Unlock()
	for _, c := range ids {
		s.addWant(c)
	}
	cleanup := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for i, c := range ids {
			delete(s.waiting[c], chans[i])
			if len(s.waiting[c]) == 0 {
				delete(s.waiting, c)
			}
		}
	}
	defer func() {
		if ctx.Err() != nil {
			time.AfterFunc(150*time.Millisecond, cleanup)
		} else {
			cleanup()
		}
	}()
	sent := false
	if n.h.Connect(ctx, s.addr) == nil {
		if st, e := n.h.NewStream(ctx, s.addr.ID, protocolID); e == nil {
			if d, ok := ctx.Deadline(); ok {
				st.SetWriteDeadline(d)
			}
			sent = m.ToNetV1(st) == nil
			if sent {
				st.CloseWrite()
			}
			defer st.Close()
		}
	}
	done := make(chan struct{}, len(ids))
	for i, c := range ids {
		go func() {
			terminal := false
			defer func() {
				if s.dropWant(c) && sent && !terminal {
					n.sendCancel(s, c)
				}
				done <- struct{}{}
			}()
			var b blocks.Block
			if sent {
				select {
				case <-ctx.Done():
					return
				case b = <-chans[i]:
					terminal = true
				}
			}
			select {
			case out <- batchReply{c, BlockResult{b, s.addr.ID}, nil}:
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
	started := time.Now()
	pending := make(map[cid.Cid]bool)
	for _, c := range ids {
		pending[c] = true
	}
	replies := make(chan batchReply, len(ids)*len(n.sources))
	active := 0
	launched := make(map[*source]bool, len(n.sources))
	todo := func() []cid.Cid {
		var out []cid.Cid
		for _, c := range ids {
			if pending[c] {
				out = append(out, c)
			}
		}
		return out
	}
	launch := func() bool {
		targets := todo()
		if len(targets) == 0 {
			return false
		}
		for _, s := range n.ranked(primary, targets...) {
			if launched[s] {
				continue
			}
			if s.dynamic && time.Since(started) < dynamicProviderStartDelay {
				continue
			}
			sendTargets := targets
			if s.dynamic {
				sendTargets = nil
				now := time.Now()
				for _, target := range targets {
					if n.wantActive(s.addr.ID, target, now) {
						sendTargets = append(sendTargets, target)
					}
				}
				if len(sendTargets) == 0 {
					continue
				}
			}
			launched[s] = true
			active += len(sendTargets)
			if s.dynamic {
				s.activations.Add(1)
			}
			go send(ctx, s, sendTargets, replies)
			return true
		}
		return false
	}
	hasDynamic := false
	for _, s := range n.sources {
		hasDynamic = hasDynamic || (n.wantFeed && s.dynamic)
	}
	moreProviders := func() bool {
		targets := todo()
		if len(targets) == 0 {
			return false
		}
		for _, s := range n.ranked(primary, targets...) {
			if launched[s] {
				continue
			}
			if !s.dynamic || time.Since(started) < dynamicProviderStartDelay {
				return true
			}
		}
		return hasDynamic && time.Since(started) < dynamicProviderRescueDelay
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	resetTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		delay := wait
		if hasDynamic {
			elapsed := time.Since(started)
			if elapsed < dynamicProviderStartDelay {
				delay = min(delay, dynamicProviderStartDelay-elapsed)
			} else if elapsed < dynamicProviderRescueDelay {
				delay = min(delay, dynamicProviderRescueDelay-elapsed)
			}
		}
		if delay <= 0 {
			delay = time.Millisecond
		}
		timer.Reset(delay)
	}
	for len(pending) > 0 {
		if ctx.Err() != nil {
			break
		}
		if active == 0 {
			launch()
			if active == 0 && !moreProviders() {
				break
			}
			resetTimer()
		}
		select {
		case <-ctx.Done():
		case <-timer.C:
			launch()
			resetTimer()
		case x := <-replies:
			active--
			b := x.r.Block
			if !pending[x.c] || b == nil || !b.Cid().Equals(x.c) || len(b.RawData()) > MaxBytes {
				continue
			}
			got, e := x.c.Prefix().Sum(b.RawData())
			if e != nil || !got.Equals(x.c) {
				continue
			}
			n.sources[x.r.ID].wins.Add(1)
			delete(pending, x.c)
			out <- x
		}
	}
	err := ctx.Err()
	if err == nil {
		err = ErrNoBlock
	}
	for c := range pending {
		out <- batchReply{c: c, err: err}
	}
}

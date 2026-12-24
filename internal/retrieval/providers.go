package retrieval

import (
	"context"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/peer"
	"sort"
	"sync"
	"time"
)

// EWMA of time to a verified response. Penalize explicit misses, never
// count a canceled loser as a failure.
type providerHealth struct {
	sync.Mutex
	cost         float64
	observations uint64
}

func (h *providerHealth) record(elapsed time.Duration, valid bool) {
	h.Lock()
	defer h.Unlock()
	sample := float64(elapsed) / float64(time.Millisecond)
	if !valid {
		sample = max(sample, 2000)
	}
	if h.observations == 0 {
		h.cost = sample
	} else {
		h.cost = 0.75*h.cost + 0.25*sample
	}
	h.observations++
}
func (h *providerHealth) snapshot() (float64, uint64) {
	h.Lock()
	defer h.Unlock()
	if h.observations == 0 {
		return 350, 0
	}
	return h.cost, h.observations
}

func (n *Network) ranked(primary peer.ID) []*source {
	peers := make([]*source, 0, len(n.sources))
	cost := map[*source]float64{}
	for _, s := range n.sources {
		if s.observeOnly {
			continue
		}
		peers = append(peers, s)
		ms, _ := s.health.snapshot()
		w := float64(s.wins.Load())
		misses := float64(s.misses.Load())
		cost[s] = (w + misses + 2) / (w + 1)
		if n.adaptive {
			cost[s] = ms * min(4.0, cost[s])
		}
	}
	sort.Slice(peers, func(i, j int) bool {
		a, b := peers[i], peers[j]
		if a.addr.ID == primary || b.addr.ID == primary {
			return a.addr.ID == primary && b.addr.ID != primary
		}
		if cost[a] == cost[b] {
			return a.addr.ID < b.addr.ID
		}
		return cost[a] < cost[b]
	})
	return peers
}

type askProvider func(context.Context, *source, cid.Cid) blocks.Block

func (n *Network) raceProviders(ctx context.Context, c cid.Cid, wait time.Duration, ask askProvider) (BlockResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	peers := n.ranked("")
	answers := make(chan BlockResult, len(peers))
	active := 0
	launch := func(count int) {
		for _, s := range peers[:count] {
			active++
			go func() {
				start := time.Now()
				b := ask(ctx, s, c)
				valid := false
				if b != nil && len(b.RawData()) <= MaxBytes {
					got, e := c.Prefix().Sum(b.RawData())
					valid = e == nil && got.Equals(c) && b.Cid().Equals(c)
				}
				if !valid {
					b = nil
				}
				if ctx.Err() == nil {
					s.health.record(time.Since(start), valid)
				}
				answers <- BlockResult{b, s.addr.ID}
			}()
		}
		peers = peers[count:]
	}
	first := len(peers)
	if n.adaptive {
		first = min(2, first)
	}
	launch(first)
	var hedge <-chan time.Time
	if len(peers) > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		hedge = timer.C
	}
	for active > 0 {
		select {
		case <-ctx.Done():
			return BlockResult{}, ctx.Err()
		case <-hedge:
			launch(len(peers))
			hedge = nil
		case r := <-answers:
			active--
			if r.Block != nil {
				n.sources[r.ID].wins.Add(1)
				return r, nil
			}
			if len(peers) > 0 {
				launch(1)
			}
		}
	}
	return BlockResult{}, ErrNoBlock
}

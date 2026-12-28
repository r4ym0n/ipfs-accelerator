package retrieval

import (
	"context"
	"sort"
	"sync"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/peer"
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

// A fresh exact want is useful only while the peer is still fetching the same
// content. R253 found useful signals concentrated within hundreds of
// milliseconds; older observations are demand evidence for intake, not a reason
// to add another outbound WANT. Activation is deliberately delayed: asking a
// peer immediately after its want-have often produces DONT_HAVE before that
// peer has fetched the block itself. If every regular provider explicitly
// misses before a want arrives, keep one short rescue window open.
const (
	dynamicProviderWindow      = time.Second
	dynamicProviderStartDelay  = 250 * time.Millisecond
	dynamicProviderRescueDelay = 300 * time.Millisecond
)

func (n *Network) wantActive(id peer.ID, c cid.Cid, now time.Time) bool {
	if n == nil || !n.wantFeed || !c.Defined() {
		return false
	}
	n.wantMu.Lock()
	at, ok := n.wantLatest[id.String()+"\x00"+c.String()]
	n.wantMu.Unlock()
	return ok && now.Sub(at) <= dynamicProviderWindow && now.Sub(at) >= 0
}

func (n *Network) ranked(primary peer.ID, target ...cid.Cid) []*source {
	now := time.Now()
	peers := make([]*source, 0, len(n.sources))
	cost := map[*source]float64{}
	for _, s := range n.sources {
		if s.observeOnly {
			active := false
			for _, targetCID := range target {
				if n.wantActive(s.addr.ID, targetCID, now) {
					active = true
					break
				}
			}
			if !s.dynamic || !active {
				continue
			}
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
		if a.dynamic != b.dynamic {
			return a.dynamic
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
	started := time.Now()
	peers := n.ranked("", c)
	answers := make(chan BlockResult, len(n.sources))
	launched := make(map[*source]bool, len(n.sources))
	active := 0
	launchSource := func(s *source) {
		if launched[s] {
			return
		}
		if s.dynamic && !n.wantActive(s.addr.ID, c, time.Now()) {
			return
		}
		launched[s] = true
		active++
		if s.dynamic {
			s.activations.Add(1)
		}
		go func() {
			start := time.Now()
			b := ask(ctx, s, c)
			valid := false
			if b != nil && len(b.RawData()) <= MaxBytes {
				got, e := c.Prefix().Sum(b.RawData())
				valid = e == nil && got.Equals(c)
				if valid && !b.Cid().Equals(c) {
					// CIDv0 dag-pb and CIDv1 dag-pb share the same multihash. Some
					// peers answer a v0 want with the equivalent v1 block prefix;
					// normalize it so DAG keys, writeback, and cache lookups keep
					// the caller's exact root representation.
					b, e = blocks.NewBlockWithCid(b.RawData(), c)
					valid = e == nil
				}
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
	dynamicAllowed := func() bool {
		return time.Since(started) >= dynamicProviderStartDelay
	}
	launchOne := func() {
		for _, s := range peers {
			if s.dynamic && !dynamicAllowed() {
				continue
			}
			if !launched[s] {
				launchSource(s)
				return
			}
		}
	}
	launchAll := func() {
		for _, s := range peers {
			if s.dynamic && !dynamicAllowed() {
				continue
			}
			launchSource(s)
		}
	}
	if n.adaptive {
		regular := 0
		for _, s := range peers {
			if s.dynamic {
				// Baseline transport order stays unchanged. Dynamic providers are
				// CID-scoped hedges, not extra always-on initial fanout.
				continue
			}
			if regular < 2 {
				regular++
				launchSource(s)
			}
		}
	} else {
		launchAll()
	}
	// Re-rank at each normal hedge point. Regular providers are launched only
	// once, so repeated points cost little, but they let a later exact want add
	// a dynamic provider while the flight is still unresolved.
	var hedge <-chan time.Time
	var timer *time.Timer
	if n.adaptive {
		timer = time.NewTimer(wait)
		defer timer.Stop()
		hedge = timer.C
	}
	hasDynamic := false
	for _, s := range n.sources {
		hasDynamic = hasDynamic || (n.wantFeed && s.dynamic)
	}
	var rescue <-chan time.Time
	if hasDynamic {
		rescueTimer := time.NewTimer(dynamicProviderRescueDelay)
		defer rescueTimer.Stop()
		rescue = rescueTimer.C
	}
	for active > 0 || rescue != nil {
		select {
		case <-ctx.Done():
			return BlockResult{}, ctx.Err()
		case <-hedge:
			peers = n.ranked("", c)
			launchAll()
			if timer != nil {
				timer.Reset(wait)
			}
		case <-rescue:
			// The normal hedge can fire just before a late exact want arrives. Give
			// that signal one final activation chance at the rescue boundary.
			peers = n.ranked("", c)
			launchAll()
			rescue = nil
		case r := <-answers:
			active--
			if r.Block != nil {
				n.sources[r.ID].wins.Add(1)
				return r, nil
			}
			launchOne()
		}
	}
	return BlockResult{}, ErrNoBlock
}

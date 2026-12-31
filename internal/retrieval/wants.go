package retrieval

import (
	"context"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	wantQueueCapacity = 4096
	wantRepeatWindow  = time.Minute
)

// WantSignal is one inbound Bitswap wantlist entry observed from a configured peer.
// It is demand evidence only, never proof that the peer has or lacks the block.
type WantSignal struct {
	CID        string `json:"cid"`
	Peer       string `json:"peer"`
	WantType   string `json:"want_type"`
	ObservedMS int64  `json:"observed_ms"`
}

func (n *Network) noteWant(id peer.ID, c cid.Cid, wantType string) {
	if n == nil || !n.wantFeed {
		return
	}
	if src := n.sources[id]; src != nil {
		src.wants.Add(1)
	}
	now := time.Now()
	key := id.String() + "\x00" + c.String()
	n.wantMu.Lock()
	if n.wantNotify == nil {
		n.wantNotify = make(chan struct{}, 1)
	}
	if n.wantSeen == nil {
		n.wantSeen = make(map[string]time.Time)
	}
	if n.wantLatest == nil {
		n.wantLatest = make(map[string]time.Time)
	}
	n.wantLatest[key] = now
	if prior, ok := n.wantSeen[key]; ok && now.Sub(prior) < wantRepeatWindow {
		n.wantFiltered.Add(1)
		n.wantMu.Unlock()
		return
	}
	n.wantSeen[key] = now
	if len(n.wantLatest) > wantQueueCapacity {
		for oldKey, at := range n.wantLatest {
			if now.Sub(at) >= wantRepeatWindow {
				delete(n.wantLatest, oldKey)
			}
		}
	}
	if len(n.wantSeen) > wantQueueCapacity {
		for oldKey, at := range n.wantSeen {
			if now.Sub(at) >= wantRepeatWindow {
				delete(n.wantSeen, oldKey)
			}
		}
		for oldKey := range n.wantSeen {
			if len(n.wantSeen) <= wantQueueCapacity {
				break
			}
			if oldKey != key {
				delete(n.wantSeen, oldKey)
			}
		}
	}
	if len(n.wantQueue) >= wantQueueCapacity {
		n.wantQueue = n.wantQueue[1:]
		n.wantDropped.Add(1)
	}
	n.wantQueue = append(n.wantQueue, WantSignal{
		CID: c.String(), Peer: id.String(), WantType: wantType, ObservedMS: now.UnixMilli(),
	})
	select {
	case n.wantNotify <- struct{}{}:
	default:
	}
	n.wantMu.Unlock()
}

// DrainWants removes up to limit oldest observations. The private intake consumer is
// intentionally single-threaded; multiple consumers would split rather than copy the queue.
func (n *Network) DrainWants(limit int) []WantSignal {
	if n == nil || limit <= 0 {
		return nil
	}
	n.wantMu.Lock()
	defer n.wantMu.Unlock()
	count := min(limit, len(n.wantQueue))
	out := append([]WantSignal(nil), n.wantQueue[:count]...)
	n.wantQueue = append([]WantSignal(nil), n.wantQueue[count:]...)
	return out
}

// WaitWants drains immediately or waits for the next observation up to wait.
func (n *Network) WaitWants(ctx context.Context, wait time.Duration, limit int) []WantSignal {
	out := n.DrainWants(limit)
	if len(out) > 0 || wait <= 0 || n == nil || !n.wantFeed {
		return out
	}
	n.wantMu.Lock()
	if n.wantNotify == nil {
		n.wantNotify = make(chan struct{}, 1)
	}
	ch := n.wantNotify
	n.wantMu.Unlock()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	case <-ch:
	}
	return n.DrainWants(limit)
}

func (n *Network) WantFeedEnabled() bool { return n != nil && n.wantFeed }
func (n *Network) WantDropped() uint64 {
	if n == nil {
		return 0
	}
	return n.wantDropped.Load()
}

func (n *Network) WantFiltered() uint64 {
	if n == nil {
		return 0
	}
	return n.wantFiltered.Load()
}

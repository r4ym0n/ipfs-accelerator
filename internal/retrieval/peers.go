package retrieval

import (
	"context"
	"errors"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"
)

// Every additional ID adds one concurrent WANT per block.
func parsePeers(addresses []string) (map[peer.ID]peer.AddrInfo, error) {
	if len(addresses) == 0 || len(addresses) > 16 {
		return nil, errors.New("expected 1 to 16 accelerator addresses")
	}
	infos := make(map[peer.ID]peer.AddrInfo)
	for _, address := range addresses {
		a, err := peer.AddrInfoFromString(strings.TrimSpace(address))
		if err != nil || len(a.Addrs) != 1 {
			return nil, errors.New("expected accelerator transport address ending in /p2p/<peer ID>")
		}
		info := infos[a.ID]
		info.ID = a.ID
		if !slices.ContainsFunc(info.Addrs, a.Addrs[0].Equal) {
			info.Addrs = append(info.Addrs, a.Addrs[0])
		}
		infos[a.ID] = info
		if len(infos) > 6 {
			return nil, errors.New("maximum 6 accelerator peers")
		}
	}
	return infos, nil
}

func (n *Network) PeerStats() map[string]any {
	rows := make([]map[string]any, 0, len(n.sources))
	for rank, s := range n.ranked("") {
		id := s.addr.ID
		cost, count := s.health.snapshot()
		rows = append(rows, map[string]any{"rank": rank + 1, "cost_ms": cost, "observations": count, "peer": id.String(), "connected": n.h.Network().Connectedness(id) == network.Connected, "background_dials": s.attempts.Load(), "verified_wins": s.wins.Load(), "dont_have": s.misses.Load()})
	}
	return map[string]any{"adaptive": n.adaptive, "self": n.h.ID().String(), "peers": rows}
}

// MaintainPeers uses only our own host. Demand may still dial immediately.
func (n *Network) MaintainPeers(ctx context.Context) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("self", n.h.ID().String())
	for id, s := range n.sources {
		go func() {
			n.h.ConnManager().Protect(id, "accelerator")
			defer n.h.ConnManager().Unprotect(id, "accelerator")
			backoff := 2 * time.Second
			log := logger.With("peer", id.String())
			online := false
			for ctx.Err() == nil {
				delay := 10 * time.Second
				start := time.Now()
				connected := n.h.Network().Connectedness(id) == network.Connected
				if !connected {
					online = false
					dial, cancel := context.WithTimeout(ctx, 5*time.Second)
					s.attempts.Add(1)
					err := n.h.Connect(dial, s.addr)
					cancel()
					if ctx.Err() != nil {
						return
					}
					if err != nil {
						delay = backoff
						backoff = min(2*backoff, time.Minute)
						log.Warn("accelerator_peer_retry", "retry_s", delay.Seconds())
					} else {
						connected = true
					}
				}
				if connected && !online {
					online = true
					backoff = 2 * time.Second
					log.Info("accelerator_peer_connected", "elapsed_ms", time.Since(start).Milliseconds())
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		}()
	}
}

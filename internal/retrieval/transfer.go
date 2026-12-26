package retrieval

import (
	"context"
	"sync"

	"github.com/libp2p/go-libp2p/core/peer"
)

type transferContextKey struct{}

// PeerTransfer counts verified-candidate block bytes delivered by one provider.
// It is payload attribution for a flight, not wire-protocol overhead.
type PeerTransfer struct {
	Blocks int64 `json:"blocks"`
	Bytes  int64 `json:"bytes"`
}

// TransferStats is shared by all provider attempts in one retrieval flight.
type TransferStats struct {
	mu    sync.Mutex
	peers map[peer.ID]*PeerTransfer
}

func NewTransferStats() *TransferStats {
	return &TransferStats{peers: map[peer.ID]*PeerTransfer{}}
}

func WithTransferStats(ctx context.Context, stats *TransferStats) context.Context {
	return context.WithValue(ctx, transferContextKey{}, stats)
}

func transferStatsFrom(ctx context.Context) *TransferStats {
	stats, _ := ctx.Value(transferContextKey{}).(*TransferStats)
	return stats
}

func (s *TransferStats) add(id peer.ID, bytes int) {
	if s == nil || bytes <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.peers[id]
	if row == nil {
		row = &PeerTransfer{}
		s.peers[id] = row
	}
	row.Blocks++
	row.Bytes += int64(bytes)
}

func (s *TransferStats) Snapshot() map[string]PeerTransfer {
	out := map[string]PeerTransfer{}
	if s == nil {
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, row := range s.peers {
		out[id.String()] = *row
	}
	return out
}

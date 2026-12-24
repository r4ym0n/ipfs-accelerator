// Package chainfeed turns raw chain block input into normalized launch hints.
package chainfeed

import (
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"ipfs-accelerator/internal/chainfeed/platforms"
)

// Hint is the normalized output consumed by the rest of the accelerator. It is
// always speculative until a confirmed chain event binds it to a token.
type Hint struct {
	Chain        string  `json:"chain"`
	Platform     string  `json:"platform"`
	Kind         string  `json:"kind"`
	CID          string  `json:"cid,omitempty"`
	RequestID    string  `json:"request_id,omitempty"`
	TxHash       string  `json:"tx_hash"`
	To           string  `json:"to,omitempty"`
	BlockNumber  uint64  `json:"block_number"`
	BlockHash    string  `json:"block_hash"`
	Extractor    string  `json:"extractor"`
	Selector     string  `json:"selector"`
	Peer         string  `json:"peer"`
	ReceivedMS   int64   `json:"received_ms"`
	BlockTimeMS  int64   `json:"block_time_ms"`
	BlockDelayMS float64 `json:"block_delay_ms"`
	Speculative  bool    `json:"speculative"`
}

// BlockInput is the normalized block view consumed by the scanner. The BSC
// adapter converts wire events into this shape, keeping platform decoding
// independent from the transport implementation.
type BlockInput struct {
	Number       uint64
	Hash         common.Hash
	Peer         string
	First        bool
	ReceivedAt   time.Time
	BlockTime    time.Time
	Transactions []*types.Transaction
}

// Stats summarizes scanner input and output.
type Stats struct {
	Blocks       uint64            `json:"blocks"`
	FirstBlocks  uint64            `json:"first_blocks"`
	Transactions uint64            `json:"transactions"`
	Hints        uint64            `json:"hints"`
	Filtered     uint64            `json:"filtered"`
	DuplicateTx  uint64            `json:"duplicate_tx"`
	PlatformHits map[string]uint64 `json:"platform_hits"`
}

// Scanner decodes creation hints from full blocks. It is safe for concurrent use.
type Scanner struct {
	decoders []platforms.Decoder

	mu     sync.Mutex
	seenTx map[common.Hash]bool
	stats  Stats
}

func NewScanner(decoders []platforms.Decoder) *Scanner {
	return &Scanner{
		decoders: decoders,
		seenTx:   make(map[common.Hash]bool),
		stats:    Stats{PlatformHits: make(map[string]uint64)},
	}
}

func (s *Scanner) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.stats
	out.PlatformHits = make(map[string]uint64, len(s.stats.PlatformHits))
	for k, v := range s.stats.PlatformHits {
		out.PlatformHits[k] = v
	}
	return out
}

func (s *Scanner) ScanBlock(ev BlockInput) []Hint {
	txs := ev.Transactions
	delayMS := float64(ev.ReceivedAt.Sub(ev.BlockTime)) / float64(time.Millisecond)

	s.mu.Lock()
	s.stats.Blocks++
	if ev.First {
		s.stats.FirstBlocks++
	}
	s.stats.Transactions += uint64(len(txs))
	s.mu.Unlock()

	var out []Hint
	for _, tx := range txs {
		hit, ok := decodeTx(tx, s.decoders)
		if !ok {
			continue
		}
		s.mu.Lock()
		if hit.Filtered {
			s.stats.Filtered++
			s.mu.Unlock()
			continue
		}
		txKey := tx.Hash()
		if s.seenTx[txKey] {
			s.stats.DuplicateTx++
			s.mu.Unlock()
			continue
		}
		s.seenTx[txKey] = true
		s.stats.Hints++
		s.stats.PlatformHits[hit.Platform]++
		s.mu.Unlock()

		to := ""
		if tx.To() != nil {
			to = tx.To().Hex()
		}
		out = append(out, Hint{
			Chain: "bsc", Platform: hit.Platform, Kind: hit.Kind,
			CID: hit.CID, RequestID: hit.RequestID,
			TxHash: tx.Hash().Hex(), To: to,
			BlockNumber: ev.Number, BlockHash: ev.Hash.Hex(),
			Extractor: hit.Extractor, Selector: hit.Selector, Peer: ev.Peer,
			ReceivedMS: ev.ReceivedAt.UnixMilli(), BlockTimeMS: ev.BlockTime.UnixMilli(),
			BlockDelayMS: delayMS, Speculative: true,
		})
	}
	return out
}

func decodeTx(tx *types.Transaction, decoders []platforms.Decoder) (platforms.Hit, bool) {
	for _, decoder := range decoders {
		if hit, ok := decoder.Decode(tx); ok {
			return hit, true
		}
	}
	return platforms.Hit{}, false
}

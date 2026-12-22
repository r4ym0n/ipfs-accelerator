package engine

import (
	"github.com/ipfs/go-cid"
	"time"
)

// Protected by flights.Mutex. Keep only completed verified writes. A hit
// reports the original receipt, never a fresh pin or renewed expiry.
type recentFlight struct {
	key    cid.Cid
	task   *flight
	expiry time.Time
}

const recentBudget = 32 << 20

func (p *flights) dropFirst() {
	p.retained -= p.recent[0].task.bytes.Load()
	p.recent[0] = recentFlight{}
	p.recent = p.recent[1:]
}
func (p *flights) lookup(c cid.Cid, now time.Time) *flight {
	for len(p.recent) > 0 && !p.recent[0].expiry.After(now) {
		p.dropFirst()
	}
	for i := len(p.recent) - 1; i >= 0; i-- {
		if p.recent[i].key.Equals(c) {
			return p.recent[i].task
		}
	}
	return nil
}
func (p *flights) remember(c cid.Cid, f *flight, now time.Time) {
	size := f.bytes.Load()
	if f.err != nil || f.writeErr != nil || len(f.blocks) == 0 || size <= 0 || size > maxBytes {
		return
	}
	for len(p.recent) >= 256 || p.retained+size > recentBudget {
		p.dropFirst()
	}
	p.recent = append(p.recent, recentFlight{c, f, now.Add(30 * time.Second)})
	p.retained += size
}

// HTTP winners may never become complete Kubo DAGs. Keep a separate
// gateway-only response, never a block or a task receipt.
type verifiedFile struct {
	key    cid.Cid
	body   []byte
	expiry time.Time
}

func (g *gatewayReader) dropFile() {
	g.verifiedBytes -= len(g.verified[0].body)
	g.verified[0] = verifiedFile{}
	g.verified = g.verified[1:]
}

// Called under g.mu when publishing the result to waiting readers.
func (g *gatewayReader) keepFile(c cid.Cid, r readResult, now time.Time) {
	if r.status != 200 || (r.winner != "pinata" && r.winner != "filebase") || len(r.data) == 0 || len(r.data) > recentBudget || len(r.data) > g.limit {
		return
	}
	for len(g.verified) >= 128 || g.verifiedBytes+len(r.data) > recentBudget {
		g.dropFile()
	}
	body := make([]byte, len(r.data))
	copy(body, r.data)
	g.verified = append(g.verified, verifiedFile{c, body, now.Add(30 * time.Second)})
	g.verifiedBytes += len(body)
}
func (g *gatewayReader) cachedFile(c cid.Cid, now time.Time) []byte {
	g.mu.Lock()
	defer g.mu.Unlock()
	for len(g.verified) > 0 && !g.verified[0].expiry.After(now) {
		g.dropFile()
	}
	for _, file := range g.verified {
		if file.key.Equals(c) && len(file.body) <= g.limit {
			return file.body
		}
	}
	return nil
}

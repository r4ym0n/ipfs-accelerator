package engine

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/ipfs/go-cid"

	"ipfs-accelerator/internal/pinning"
)

// Protected by flights.Mutex. Keep only completed verified writes. A hit
// reports the original receipt, while cache lifetime may be renewed.
type recentFlight struct {
	key    cid.Cid
	task   *flight
	expiry time.Time
}

type copycatCacheConfig struct {
	fileLimit      int
	hotTTL         time.Duration
	lowTTL         time.Duration
	gatewayTTL     time.Duration
	hotEntries     int
	lowEntries     int
	gatewayEntries int
	hotBytes       int64
	lowBytes       int64
	gatewayBytes   int64
}

func defaultCopycatCacheConfig() copycatCacheConfig {
	return copycatCacheConfig{
		fileLimit:      maxBytes,
		hotTTL:         300 * time.Second,
		lowTTL:         60 * time.Second,
		gatewayTTL:     300 * time.Second,
		hotEntries:     512,
		lowEntries:     128,
		gatewayEntries: 256,
		hotBytes:       64 << 20,
		lowBytes:       16 << 20,
		gatewayBytes:   48 << 20,
	}
}

func envBoundedInt(name string, fallback, low, high int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < low || n > high {
		return 0, fmt.Errorf("%s must be an integer in [%d,%d]", name, low, high)
	}
	return n, nil
}

func copycatConfigFromEnv() (copycatCacheConfig, error) {
	cfg := defaultCopycatCacheConfig()
	values := []struct {
		name                string
		fallback, low, high int
		assign              func(int)
	}{
		{"ENGINE_COPYCAT_TTL_SECONDS", int(cfg.hotTTL / time.Second), 1, 86400, func(n int) { cfg.hotTTL = time.Duration(n) * time.Second }},
		{"ENGINE_SPECULATIVE_CACHE_TTL_SECONDS", int(cfg.lowTTL / time.Second), 1, 86400, func(n int) { cfg.lowTTL = time.Duration(n) * time.Second }},
		{"GATEWAY_COPYCAT_TTL_SECONDS", int(cfg.gatewayTTL / time.Second), 1, 86400, func(n int) { cfg.gatewayTTL = time.Duration(n) * time.Second }},
		{"ENGINE_COPYCAT_ENTRIES", cfg.hotEntries, 1, 100000, func(n int) { cfg.hotEntries = n }},
		{"ENGINE_SPECULATIVE_CACHE_ENTRIES", cfg.lowEntries, 1, 100000, func(n int) { cfg.lowEntries = n }},
		{"GATEWAY_COPYCAT_ENTRIES", cfg.gatewayEntries, 1, 100000, func(n int) { cfg.gatewayEntries = n }},
		{"ENGINE_COPYCAT_MAX_MB", int(cfg.hotBytes >> 20), 1, 1024, func(n int) { cfg.hotBytes = int64(n) << 20 }},
		{"ENGINE_SPECULATIVE_CACHE_MAX_MB", int(cfg.lowBytes >> 20), 1, 1024, func(n int) { cfg.lowBytes = int64(n) << 20 }},
		{"GATEWAY_COPYCAT_MAX_MB", int(cfg.gatewayBytes >> 20), 1, 1024, func(n int) { cfg.gatewayBytes = int64(n) << 20 }},
	}
	for _, item := range values {
		n, err := envBoundedInt(item.name, item.fallback, item.low, item.high)
		if err != nil {
			return cfg, err
		}
		item.assign(n)
	}
	return cfg, nil
}

func (c copycatCacheConfig) normalized() copycatCacheConfig {
	d := defaultCopycatCacheConfig()
	if c.fileLimit <= 0 {
		c.fileLimit = d.fileLimit
	}
	if c.hotTTL <= 0 {
		c.hotTTL = d.hotTTL
	}
	if c.lowTTL <= 0 {
		c.lowTTL = d.lowTTL
	}
	if c.gatewayTTL <= 0 {
		c.gatewayTTL = d.gatewayTTL
	}
	if c.hotEntries <= 0 {
		c.hotEntries = d.hotEntries
	}
	if c.lowEntries <= 0 {
		c.lowEntries = d.lowEntries
	}
	if c.gatewayEntries <= 0 {
		c.gatewayEntries = d.gatewayEntries
	}
	if c.hotBytes <= 0 {
		c.hotBytes = d.hotBytes
	}
	if c.lowBytes <= 0 {
		c.lowBytes = d.lowBytes
	}
	if c.gatewayBytes <= 0 {
		c.gatewayBytes = d.gatewayBytes
	}
	return c
}

func dropRecentFirst(rows []recentFlight, retained *int64) []recentFlight {
	*retained -= rows[0].task.bytes.Load()
	rows[0] = recentFlight{}
	return rows[1:]
}

func lookupRecent(rows []recentFlight, retained *int64, c cid.Cid, now time.Time) ([]recentFlight, int) {
	for len(rows) > 0 && !rows[0].expiry.After(now) {
		rows = dropRecentFirst(rows, retained)
	}
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i].key.Equals(c) {
			return rows, i
		}
	}
	return rows, -1
}

func moveRecentBack(rows []recentFlight, index int, expiry time.Time) []recentFlight {
	hit := rows[index]
	hit.expiry = expiry
	copy(rows[index:], rows[index+1:])
	rows[len(rows)-1] = recentFlight{}
	rows = rows[:len(rows)-1]
	return append(rows, hit)
}

func takeRecent(rows []recentFlight, retained *int64, index int) ([]recentFlight, recentFlight) {
	hit := rows[index]
	*retained -= hit.task.bytes.Load()
	copy(rows[index:], rows[index+1:])
	rows[len(rows)-1] = recentFlight{}
	return rows[:len(rows)-1], hit
}

func (p *flights) cacheConfig() copycatCacheConfig {
	return p.copycat.normalized()
}

func (p *flights) observeCopycat() {
	if p.obs == nil {
		return
	}
	p.obs.copycatTier("hot", len(p.recentHot), p.retainedHot)
	p.obs.copycatTier("speculative", len(p.recentLow), p.retainedLow)
}

func (p *flights) lookupTier(c cid.Cid, now time.Time, nonSpeculative bool) (*flight, string) {
	cfg := p.cacheConfig()
	rows, hotIndex := lookupRecent(p.recentHot, &p.retainedHot, c, now)
	p.recentHot = rows
	rows, lowIndex := lookupRecent(p.recentLow, &p.retainedLow, c, now)
	p.recentLow = rows
	if hotIndex >= 0 {
		hit := p.recentHot[hotIndex].task
		if nonSpeculative {
			p.recentHot = moveRecentBack(p.recentHot, hotIndex, now.Add(cfg.hotTTL))
		}
		p.retained = p.retainedHot + p.retainedLow
		p.observeCopycat()
		return hit, "recent_hot"
	}
	if lowIndex >= 0 {
		hit := p.recentLow[lowIndex].task
		if nonSpeculative {
			size := hit.bytes.Load()
			if size <= cfg.hotBytes {
				var row recentFlight
				p.recentLow, row = takeRecent(p.recentLow, &p.retainedLow, lowIndex)
				for len(p.recentHot) >= cfg.hotEntries || p.retainedHot+size > cfg.hotBytes {
					p.recentHot = dropRecentFirst(p.recentHot, &p.retainedHot)
				}
				row.expiry = now.Add(cfg.hotTTL)
				p.recentHot = append(p.recentHot, row)
				p.retainedHot += size
			}
		}
		p.retained = p.retainedHot + p.retainedLow
		p.observeCopycat()
		return hit, "recent_low"
	}
	p.retained = p.retainedHot + p.retainedLow
	p.observeCopycat()
	return nil, ""
}

func (p *flights) lookup(c cid.Cid, now time.Time) *flight {
	f, _ := p.lookupTier(c, now, false)
	return f
}

// warmEvidence is a read-only admission probe. It deliberately does not renew
// cache entries, mark hot evidence, or count a retrieval admission.
func (p *flights) warmEvidence(c cid.Cid, now time.Time) bool {
	p.Lock()
	defer p.Unlock()
	if p.active[c] != nil {
		return true
	}
	for _, rows := range [][]recentFlight{p.recentHot, p.recentLow} {
		for _, row := range rows {
			if row.key.Equals(c) && row.expiry.After(now) {
				return true
			}
		}
	}
	state, pending := pinning.State(p.pins.Current(c))
	return state == "ok" || pending
}

func hotRecent(f *flight) bool {
	return f.hotEvidence || f.priority >= confirmed || f.origin != "speculative"
}

func cacheableFile(c cid.Cid, f *flight, limit int) bool {
	size := f.bytes.Load()
	if f.err != nil || f.writeErr != nil || len(f.blocks) == 0 || size <= 0 {
		return false
	}
	return fileSizeWithinLimit(c, f.blocks, limit)
}

func (p *flights) remember(c cid.Cid, f *flight, now time.Time) {
	size := f.bytes.Load()
	cfg := p.cacheConfig()
	if !cacheableFile(c, f, cfg.fileLimit) {
		return
	}
	if hotRecent(f) {
		if size > cfg.hotBytes {
			return
		}
		for len(p.recentHot) >= cfg.hotEntries || p.retainedHot+size > cfg.hotBytes {
			p.recentHot = dropRecentFirst(p.recentHot, &p.retainedHot)
		}
		p.recentHot = append(p.recentHot, recentFlight{c, f, now.Add(cfg.hotTTL)})
		p.retainedHot += size
	} else {
		if size > cfg.lowBytes {
			return
		}
		for len(p.recentLow) >= cfg.lowEntries || p.retainedLow+size > cfg.lowBytes {
			p.recentLow = dropRecentFirst(p.recentLow, &p.retainedLow)
		}
		p.recentLow = append(p.recentLow, recentFlight{c, f, now.Add(cfg.lowTTL)})
		p.retainedLow += size
	}
	p.retained = p.retainedHot + p.retainedLow
	p.observeCopycat()
}

// HTTP winners may never become complete Kubo DAGs. Keep a separate
// gateway-only response, never a block or a task receipt.
type verifiedFile struct {
	key    cid.Cid
	body   []byte
	expiry time.Time
}

func (g *gatewayReader) cacheConfig() copycatCacheConfig {
	return g.copycat.normalized()
}

func (g *gatewayReader) observeCopycat() {
	if g.obs != nil {
		g.obs.copycatTier("gateway", len(g.verified), int64(g.verifiedBytes))
	}
}

func (g *gatewayReader) dropFile() {
	g.verifiedBytes -= len(g.verified[0].body)
	g.verified[0] = verifiedFile{}
	g.verified = g.verified[1:]
}

// Called under g.mu when publishing the result to waiting readers.
func (g *gatewayReader) keepFile(c cid.Cid, r readResult, now time.Time) {
	cfg := g.cacheConfig()
	if r.status != 200 || r.winner != "filebase" || len(r.data) == 0 || int64(len(r.data)) > cfg.gatewayBytes || len(r.data) > g.limit {
		return
	}
	for len(g.verified) >= cfg.gatewayEntries || int64(g.verifiedBytes+len(r.data)) > cfg.gatewayBytes {
		g.dropFile()
	}
	body := make([]byte, len(r.data))
	copy(body, r.data)
	g.verified = append(g.verified, verifiedFile{c, body, now.Add(cfg.gatewayTTL)})
	g.verifiedBytes += len(body)
	g.observeCopycat()
}

func (g *gatewayReader) cachedFile(c cid.Cid, now time.Time) []byte {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cachedFileLocked(c, now)
}

// cachedFileLocked is called with g.mu held.
func (g *gatewayReader) cachedFileLocked(c cid.Cid, now time.Time) []byte {
	for len(g.verified) > 0 && !g.verified[0].expiry.After(now) {
		g.dropFile()
	}
	for i := len(g.verified) - 1; i >= 0; i-- {
		file := g.verified[i]
		if file.key.Equals(c) && len(file.body) <= g.limit {
			file.expiry = now.Add(g.cacheConfig().gatewayTTL)
			copy(g.verified[i:], g.verified[i+1:])
			g.verified[len(g.verified)-1] = verifiedFile{}
			g.verified = append(g.verified[:len(g.verified)-1], file)
			g.observeCopycat()
			return file.body
		}
	}
	g.observeCopycat()
	return nil
}

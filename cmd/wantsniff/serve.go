// serve.go implements the reciprocity half of wantsniff: a byte-bounded
// in-memory block cache, a rate-limited HTTP gateway fetcher that fills it
// for sighted wants, and bitswap response writers so the node serves blocks
// it holds. R287 showed pure leech sniffers get deprioritized out of bot
// broadcast sets within hours; serving held blocks is what keeps the want
// visibility channel alive.
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/ipfs/boxo/bitswap/message/pb"
	dagpb "github.com/ipfs/boxo/ipld/merkledag/pb"
	cid "github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/network"
	msgio "github.com/libp2p/go-msgio"
	"github.com/multiformats/go-multihash"
	"google.golang.org/protobuf/proto"
)

// peerScores tracks how pump-relevant each peer's wantlist is. The scoring
// signal: a want we could actually fetch from the Pinata trustless gateway —
// the pump/memecoin ecosystem pins there, so pinata-hosted wants mark hot
// peers (indexer bots, creation infrastructure). Hot peers get connection
// protection and fetch priority; random peers get neither. This is the
// hot-peer-centric design: a handful of right peers beats a thousand random.
type peerScores struct {
	mu    sync.Mutex
	score map[string]int
	noise map[string]int
}

func newPeerScores() *peerScores {
	return &peerScores{score: map[string]int{}, noise: map[string]int{}}
}

func (p *peerScores) hit(peer string) {
	if peer == "" {
		return
	}
	p.mu.Lock()
	p.score[peer]++
	p.mu.Unlock()
}

func (p *peerScores) miss(peer string) {
	if peer == "" {
		return
	}
	p.mu.Lock()
	p.noise[peer]++
	p.mu.Unlock()
}

func (p *peerScores) get(peer string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.score[peer]
}

func (p *peerScores) topStrings(n int) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	type kv struct {
		k string
		v int
	}
	all := make([]kv, 0, len(p.score))
	for k, v := range p.score {
		all = append(all, kv{k, v})
	}
	for i := 0; i < len(all); i++ {
		for j := i + 1; j < len(all); j++ {
			if all[j].v > all[i].v {
				all[i], all[j] = all[j], all[i]
			}
		}
	}
	out := make([]string, 0, n)
	for i := 0; i < len(all) && i < n; i++ {
		out = append(out, fmt.Sprintf("%s…:%d", all[i].k[:12], all[i].v))
	}
	return out
}

// blockCache is a byte-bounded LRU keyed by multihash hex.
type blockCache struct {
	mu     sync.Mutex
	max    int
	used   int
	blocks map[string][]byte
	ring   []string
	pos    int
	have   map[string]struct{}
}

func newBlockCache(maxBytes int) *blockCache {
	return &blockCache{max: maxBytes, blocks: map[string][]byte{}, have: map[string]struct{}{}}
}

func (c *blockCache) get(k string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.blocks[k]
	return b, ok
}

func (c *blockCache) put(k string, b []byte) {
	if len(b) > c.max/4 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.blocks[k]; ok {
		return
	}
	for c.used+len(b) > c.max && len(c.ring) > 0 {
		victim := c.ring[c.pos]
		c.pos = (c.pos + 1) % len(c.ring)
		if vb, ok := c.blocks[victim]; ok {
			c.used -= len(vb)
			delete(c.blocks, victim)
		}
	}
	if len(c.ring) < 4096 {
		c.ring = append(c.ring, k)
	} else {
		// overwriting a full ring slot orphans the victim unless it is deleted
		// here: no ring entry references it anymore, so it would never be
		// evicted again and the cache leaks one block per overwrite
		victim := c.ring[c.pos]
		if victim != k {
			if vb, ok := c.blocks[victim]; ok {
				c.used -= len(vb)
				delete(c.blocks, victim)
			}
		}
		c.ring[c.pos] = k
		c.pos = (c.pos + 1) % len(c.ring)
	}
	c.blocks[k] = b
	c.used += len(b)
}

func (c *blockCache) size() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.blocks), c.used
}

// fetcher dedupes and rate-limits HTTP gateway fetches for sighted wants.
// R291: pinata replication lag is minutes-scale — 8/8 sighted-never-validated
// mint metadata fetchable in 32-538ms when probed 25+ minutes after the window,
// yet the flat 12s x 4 envelope (48s) converted only marginally (30.8% -> 32.8%
// sighted-to-validated). The schedule now stretches across ~7.5 minutes.
var retrySchedule = []time.Duration{
	12 * time.Second,
	30 * time.Second,
	60 * time.Second,
	2 * time.Minute,
	4 * time.Minute,
}

type fetcher struct {
	cache     *blockCache
	inflight  sync.Map
	negmu     sync.Mutex
	negcache  map[string]time.Time
	retries   map[string]int
	retryPend map[string]bool
	gateways  []string
	client    *http.Client
	sem       chan struct{}
	losem     chan struct{}
	maxBlock  int
	served    *int64
	mu        sync.Mutex
	stats     map[string]int64
	scores    *peerScores
	onHot     func(peer string)
	// gatewayBackoffUntil gates all gateway fetches after a 429: hammering a
	// rate-limiting shared-IP gateway multiplies the limiter window (R295:
	// 1589 429s in 40min per instance after the dag-pb fix multiplied fetch
	// volume), and hot-lane retries already requeue the failure later.
	backoffMu             sync.Mutex
	gatewayBackoffUntil   time.Time
	gatewayBackoffStrikes int
}

func newFetcher(cache *blockCache, gateways []string, workers, maxBlock int) *fetcher {
	return &fetcher{
		negcache:  map[string]time.Time{},
		retries:   map[string]int{},
		retryPend: map[string]bool{},
		cache:     cache,
		gateways:  gateways,
		client:    &http.Client{Timeout: 6 * time.Second},
		sem:       make(chan struct{}, workers),
		losem:     make(chan struct{}, 2),
		maxBlock:  maxBlock,
		stats:     map[string]int64{},
	}
}

// inGatewayBackoff reports whether gateway fetches are paused after a 429.
func (f *fetcher) inGatewayBackoff() bool {
	f.backoffMu.Lock()
	defer f.backoffMu.Unlock()
	return time.Now().Before(f.gatewayBackoffUntil)
}

// gatewayBackoffRemaining reports the time left in the current cooldown.
func (f *fetcher) gatewayBackoffRemaining() time.Duration {
	f.backoffMu.Lock()
	defer f.backoffMu.Unlock()
	return time.Until(f.gatewayBackoffUntil)
}

// noteGateway429 escalates a bounded backoff: Retry-After when the gateway
// sends one, otherwise 5s doubling per consecutive strike capped at 60s,
// with up to 25% jitter so the fleet's instances do not synchronize their
// retry bursts against the shared-IP limiter.
func (f *fetcher) noteGateway429(retryAfter string) {
	f.backoffMu.Lock()
	defer f.backoffMu.Unlock()
	var d time.Duration
	secs := 0
	if n, err := strconv.Atoi(strings.TrimSpace(retryAfter)); err == nil {
		secs = n
	} else if ts, err := http.ParseTime(retryAfter); err == nil {
		// Retry-After also allows an HTTP date; honoring it keeps new wants
		// off the gateway until its stated retry time.
		secs = int(time.Until(ts).Seconds())
	}
	if time.Since(f.gatewayBackoffUntil) > time.Minute && f.gatewayBackoffStrikes > 0 {
		// a quiet minute after the cooldown means the limiter recovered:
		// decay the escalation or strikes accumulate into permanent muting
		f.gatewayBackoffStrikes = 0
	}
	if secs > 0 {
		// clamp: an absurd or huge Retry-After both overflows the duration
		// math below (negative jitter bound panics rand.Int63n) and, past a
		// few minutes, describes a dead gateway rather than a cooldown.
		d = time.Duration(minInt(secs, 300)) * time.Second
	} else {
		f.gatewayBackoffStrikes++
		d = time.Duration(5<<uint(minInt(f.gatewayBackoffStrikes-1, 4))) * time.Second
	}
	jitter := time.Duration(rand.Int63n(int64(d/4) + 1))
	until := time.Now().Add(d + jitter)
	if until.After(f.gatewayBackoffUntil) {
		f.gatewayBackoffUntil = until
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// classifyBlockShape reports pump-relevant shapes: token metadata JSON
// (name/symbol/image string keys) or image magic bytes. Hot-peer scoring
// uses this — pinata-fetchability alone is too weak, since general
// indexers fetch plenty of pinata-hosted noise.
// extractImageCID parses token metadata JSON and returns the ipfs image
// CID text (raw or dag-pb form as written). Handles ipfs://, gateway URLs
// and bare CIDs.
func extractImageCID(b []byte) string {
	if idx := indexByteIn(b, '{'); idx >= 0 && idx < 512 {
		b = b[idx:]
	}
	var o map[string]interface{}
	if decodeFirstJSON(b, &o) != nil {
		return ""
	}
	img, _ := o["image"].(string)
	if img == "" {
		return ""
	}
	if strings.HasPrefix(img, "ipfs://") {
		img = strings.TrimPrefix(img, "ipfs://")
	} else if strings.Contains(img, "/ipfs/") {
		parts := strings.Split(img, "/ipfs/")
		img = parts[len(parts)-1]
	}
	img = strings.Trim(img, "/ \t\n\r\"")
	if i := strings.IndexAny(img, "?#"); i >= 0 {
		img = img[:i]
	}
	if len(img) < 40 || len(img) > 80 {
		return ""
	}
	if _, err := cid.Decode(img); err != nil {
		return ""
	}
	return img
}

// decodeFirstJSON unmarshals the first JSON object in b, tolerating
// trailing bytes. dag-pb UnixFS file nodes wrap the payload in a protobuf
// envelope whose filesize field trails the JSON — strict json.Unmarshal
// rejects the trailing bytes, which made every v0/dag-pb-wrapped pump
// metadata block unclassifiable (R293: 0/148 v0 converted vs 65/72 raw).
func decodeFirstJSON(b []byte, o *map[string]interface{}) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	return dec.Decode(o)
}

// validatedEmit carries a pump-validated sighting downstream: the sniffer
// itself fetched and classified the block, so consumers can admit at hint
// trust without re-validating.
type validatedRow struct {
	Type   string `json:"type"`
	TimeMs int64  `json:"time_ms"`
	MH     string `json:"mh"`
	CID    string `json:"cid,omitempty"`
	Image  string `json:"image,omitempty"`
	Peer   string `json:"peer,omitempty"`
}

var validatedSink func(validatedRow)

func emitValidated(r validatedRow) {
	if validatedSink != nil {
		validatedSink(r)
	}
}

func indexByteIn(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

func classifyBlockShape(b []byte) string {
	// image magic at offset 0 is unambiguous and must win over the json
	// scan: a small image carrying an embedded json text chunk otherwise
	// misclassifies as json now that trailing bytes are tolerated.
	if len(b) > 4 && b[0] == 0x89 && b[1] == 'P' && b[2] == 'N' && b[3] == 'G' {
		return "image"
	}
	if len(b) > 2 && b[0] == 0xff && b[1] == 0xd8 {
		return "image"
	}
	if len(b) > 4 && string(b[:4]) == "GIF8" {
		return "image"
	}
	if len(b) > 4 && string(b[:4]) == "RIFF" {
		return "image"
	}
	trim := b
	for len(trim) > 0 && (trim[0] == ' ' || trim[0] == '\n' || trim[0] == '\t' || trim[0] == '\r') {
		trim = trim[1:]
	}
	if len(trim) > 0 && trim[0] != '{' && len(b) < 8192 {
		// dag-pb wrapped small json: the payload sits inside protobuf bytes
		if idx := indexByteIn(b, '{'); idx >= 0 && idx < 512 {
			trim = b[idx:]
		}
	}
	if len(trim) > 0 && trim[0] == '{' {
		var o map[string]interface{}
		if decodeFirstJSON(trim, &o) == nil {
			_, nok := o["name"].(string)
			_, sok := o["symbol"].(string)
			_, iok := o["image"].(string)
			if nok && sok && iok {
				return "pump_metadata"
			}
			return "json"
		}
	}
	return "other"
}

func cidStringFromMH(mhhex string, codec uint64) string {
	b, err := hex.DecodeString(mhhex)
	if err != nil {
		return ""
	}
	m, err := multihash.Cast(b)
	if err != nil {
		return ""
	}
	return cid.NewCidV1(codec, m).String()
}

func (f *fetcher) stat(k string) {
	f.mu.Lock()
	f.stats[k]++
	f.mu.Unlock()
}

// coldIndex/coldTotal partition cold-lane noise fetches across fleet
// instances sharing one egress IP. Overridable for tests.
var coldIndex = envInt("WANTSNIFF_COLD_INDEX", 0)
var coldTotal = envInt("WANTSNIFF_COLD_TOTAL", 1)

// trigger starts an async fetch unless cached or already in flight.
// srcPeer attributes the want for hot-peer scoring; empty is fine.
func (f *fetcher) trigger(mhhex string, srcPeer ...string) {
	peer := ""
	if len(srcPeer) > 0 {
		peer = srcPeer[0]
	}
	// priority: wants from positively-scored peers and their expansion/prewarm
	// chains skip the noise lane; cold-peer wants are capped at losem workers
	// so pump validation is never starved by unfetchable mesh noise.
	hot := peer == "" || f.scores == nil || f.scores.get(peer) > 0
	if _, ok := f.cache.get(mhhex); ok {
		return
	}
	// cold-lane fleet partition (R295/R297): ~97% of want volume is noise that
	// never validates, and sixteen instances share one egress IP — fetching
	// every cold want on every instance multiplied the pinata rate 16x and
	// caused the 429 storm that collapsed coverage. Hash-partition cold wants
	// across the fleet so each noise item is fetched by at most one instance;
	// hot-lane fetches are unaffected, and hot-peer bootstrapping still works
	// because a pump bot's want stream validates through its partition share.
	if !hot && coldTotal > 1 {
		if v, err := strconv.ParseUint(mhhex[:8], 16, 32); err == nil {
			if int(uint32(v)%uint32(coldTotal)) != coldIndex {
				f.stat("cold_partition_skip")
				return
			}
		}
	}
	f.negmu.Lock()
	negAt, neg := f.negcache[mhhex]
	// replication-lag 404s clear within seconds on pinata; hot-lane content
	// (scored pump bots) retries quickly or validation of fresh mints dies to
	// a two-minute penalty for a fetch that simply ran ahead of replication.
	negTTL := 2 * time.Minute
	if hot {
		negTTL = 10 * time.Second
	}
	if neg && time.Since(negAt) > negTTL {
		delete(f.negcache, mhhex)
		neg = false
	}
	if len(f.negcache) > 20000 {
		for k := range f.negcache {
			delete(f.negcache, k)
			// retries/retryPend deliberately survive pruning: a pending timer
			// must not get a fresh budget when its entry is evicted. Successful
			// fetches clear retries, and entries stop growing at the retry cap.
			if len(f.negcache) <= 10000 {
				break
			}
		}
	}
	f.negmu.Unlock()
	if neg {
		return
	}
	if _, loaded := f.inflight.LoadOrStore(mhhex, struct{}{}); loaded {
		return
	}
	if hot {
		select {
		case f.sem <- struct{}{}:
		default:
			f.inflight.Delete(mhhex)
			f.stat("admission_drop_hot")
			// bots send a fresh mint's want exactly once and hot workers sit
			// busy for seconds on replication-lag fetches, so a plain drop
			// loses the mint's only validation. Lane saturation is the same
			// failure shape as a replication-lag 404 — run it through the
			// bounded retry machinery instead of dropping silently.
			f.scheduleRetry(mhhex, peer, true)
			return
		}
	} else {
		select {
		case f.losem <- struct{}{}:
		default:
			f.inflight.Delete(mhhex)
			f.stat("admission_drop_cold")
			return
		}
	}
	go func() {
		sentRequest := false
		defer func() {
			if hot {
				<-f.sem
			} else {
				<-f.losem
			}
			f.inflight.Delete(mhhex)
			if _, ok := f.cache.get(mhhex); !ok {
				f.negmu.Lock()
				f.negcache[mhhex] = time.Now()
				f.negmu.Unlock()
				if hot {
					f.scheduleRetry(mhhex, peer, sentRequest)
				}
			} else {
				// success clears the retry budget so recovery does not leak entries
				f.negmu.Lock()
				delete(f.retries, mhhex)
				f.negmu.Unlock()
			}
		}()
		// raw codec first: pump metadata/images are raw-leaf or dag-pb; the
		// gateway path is multihash-keyed for trustless retrieval, so codec
		// choice only shapes the URL, not what we verify.
		cs := cidStringFromMH(mhhex, 0x55)
		if cs == "" {
			return
		}
		if f.inGatewayBackoff() {
			f.stat("fetch_backoff_skip")
			return
		}
		for _, gw := range f.gateways {
			url := strings.Replace(gw, "{cid}", cs, 1)
			req, err := http.NewRequestWithContext(context.Background(), "GET", url, nil)
			if err != nil {
				continue
			}
			req.Header.Set("Accept", "application/vnd.ipld.raw")
			req.Header.Set("User-Agent", "ipfs-accelerator-lab/1")
			sentRequest = true
			resp, err := f.client.Do(req)
			if err != nil {
				f.stat("fetch_error")
				continue
			}
			if resp.StatusCode == 429 {
				retryAfter := resp.Header.Get("Retry-After")
				resp.Body.Close()
				f.noteGateway429(retryAfter)
				f.stat("fetch_429")
				return
			}
			body, err := io.ReadAll(io.LimitReader(resp.Body, int64(f.maxBlock)+1))
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || len(body) == 0 || len(body) > f.maxBlock {
				f.stat("fetch_miss")
				continue
			}
			// verify the block hashes to the wanted multihash
			mhb, err := hex.DecodeString(mhhex)
			if err != nil {
				return
			}
			dec, err := multihash.Decode(mhb)
			if err != nil {
				return
			}
			sum, err := multihash.Sum(body, dec.Code, -1)
			if err != nil || sum.HexString() != mhhex {
				f.stat("fetch_bad_hash")
				continue
			}
			f.cache.put(mhhex, body)
			f.stat("fetch_ok")
			shape := classifyBlockShape(body)
			f.stat("shape_" + shape)
			// recursive prewarm: a dag-pb root is useless for serving unless we
			// also hold its leaves; pump images are one-level raw-leaf dags.
			// gated on pump shape or a positively-scored peer so random mesh
			// noise cannot amplify fetch traffic.
			expand := shape == "pump_metadata" || shape == "image"
			if !expand && f.scores != nil && peer != "" && f.scores.get(peer) > 0 {
				expand = true
			}
			if expand {
				var node dagpb.PBNode
				if proto.Unmarshal(body, &node) == nil {
					links := node.GetLinks()
					if len(links) > 0 && len(links) <= 1024 {
						f.stat("dagpb_expand")
						for _, l := range links {
							if lc, err := cid.Cast(l.GetHash()); err == nil {
								lmh := multihash.Multihash(lc.Hash()).HexString()
								if len(lmh) == 68 {
									go f.trigger(lmh, peer)
								}
							}
						}
					}
				}
			}
			if f.scores != nil && peer != "" {
				if shape == "pump_metadata" || shape == "image" {
					f.scores.hit(peer)
					if f.onHot != nil && f.scores.get(peer) >= 3 {
						f.onHot(peer)
					}
				} else {
					f.scores.miss(peer)
				}
			}
			if shape == "pump_metadata" {
				vr := validatedRow{Type: "pump_meta", MH: mhhex, CID: cs, Peer: peer}
				if img := extractImageCID(body); img != "" {
					vr.Image = img
					emitValidated(vr)
					// speculative image prewarm: the image is the asset that
					// matters downstream; fetch it into the serving cache now.
					if pc, err := cid.Decode(img); err == nil {
						imh := multihash.Multihash(pc.Hash()).HexString()
						if len(imh) == 68 {
							go f.trigger(imh, peer)
						}
					}
				} else {
					emitValidated(vr)
				}
			} else if shape == "image" {
				emitValidated(validatedRow{Type: "pump_image", MH: mhhex, CID: cs, Peer: peer})
			}
			return
		}
	}()
}

var serveCount struct {
	mu     sync.Mutex
	blocks int64
	haves  int64
	dhaves int64
}

func bumpServe(blocks, haves, dhaves int64) {
	serveCount.mu.Lock()
	serveCount.blocks += blocks
	serveCount.haves += haves
	serveCount.dhaves += dhaves
	serveCount.mu.Unlock()
}

// serveEntry writes one response message for a wantlist entry if we hold the
// block. Returns true when a response was written.
// scheduleRetry runs the bounded hot-lane retry machinery: bots want-have
// fresh content exactly once, so a passive negative-cache expiry never
// re-fires the fetch — replication-lag 404s (and hot-lane saturation drops)
// would then permanently kill validation of fresh mints even though the
// content is fetchable in ~40ms minutes later. The shared budget is spent
// once per real failure or drop; a pending timer is never duplicated.
func (f *fetcher) scheduleRetry(mhhex, peer string, sentRequest bool) {
	f.negmu.Lock()
	tries := f.retries[mhhex]
	if tries >= len(retrySchedule) {
		f.negmu.Unlock()
		return
	}
	if f.retryPend[mhhex] {
		// a repeat failure can land before the original timer fires; the
		// shared budget is spent per failure, so only the first timer is
		// allowed to exist or retries compress.
		f.negmu.Unlock()
		return
	}
	// a pure backoff skip never reached the gateway: the retry budget is for
	// real fetch failures, so skipping must not spend it or a long gateway
	// cooldown burns all retries without a single request sent. An admission
	// drop is different: workers were genuinely busy, so it spends budget.
	if sentRequest {
		f.retries[mhhex] = tries + 1
	}
	f.retryPend[mhhex] = true
	f.negmu.Unlock()
	delay := retrySchedule[tries]
	if !sentRequest {
		if rem := f.gatewayBackoffRemaining() + time.Second; rem > delay {
			delay = rem
		}
	}
	time.AfterFunc(delay, func() {
		f.negmu.Lock()
		delete(f.negcache, mhhex)
		delete(f.retryPend, mhhex)
		f.negmu.Unlock()
		f.trigger(mhhex, peer)
	})
}

func serveEntry(w *msgioWriter, entryCidBytes []byte, wantHave bool, cache *blockCache, sendDontHave bool) bool {
	c, err := cid.Cast(entryCidBytes)
	if err != nil {
		return false
	}
	mhhex := multihash.Multihash(c.Hash()).HexString()
	block, ok := cache.get(mhhex)
	resp := &pb.Message{}
	if ok {
		if wantHave {
			resp.BlockPresences = []*pb.Message_BlockPresence{
				{Cid: entryCidBytes, Type: pb.Message_Have},
			}
		} else {
			resp.Payload = []*pb.Message_Block{
				{Prefix: c.Prefix().Bytes(), Data: block},
			}
		}
	} else {
		if !sendDontHave {
			return false
		}
		resp.BlockPresences = []*pb.Message_BlockPresence{
			{Cid: entryCidBytes, Type: pb.Message_DontHave},
		}
	}
	buf, err := proto.Marshal(resp)
	if err != nil {
		return false
	}
	if w.write(buf) != nil {
		return false
	}
	if ok {
		if wantHave {
			bumpServe(0, 1, 0)
		} else {
			bumpServe(1, 0, 0)
		}
	} else {
		bumpServe(0, 0, 1)
	}
	return true
}

type msgioWriter struct {
	mu sync.Mutex
	w  msgio.WriteCloser
	st network.Stream
}

func (m *msgioWriter) write(buf []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// bounded write deadline: without it a peer that never reads (or TCP
	// backpressure) wedges this stream's read loop forever on WriteMsg,
	// which is one of the decay-candidate mechanisms (R302)
	if m.st != nil {
		m.st.SetWriteDeadline(time.Now().Add(15 * time.Second))
	}
	err := m.w.WriteMsg(buf)
	if err != nil && m.st != nil {
		// a timeout mid-frame leaves the peer with a corrupt partial message
		// it can never decode past; further writes on this stream are garbage
		// either way, so tear it down and let the read loop exit.
		m.st.Reset()
	}
	return err
}

func serveStatsLine(cache *blockCache, f *fetcher) string {
	n, used := cache.size()
	f.mu.Lock()
	parts := make([]string, 0, len(f.stats))
	for k, v := range f.stats {
		parts = append(parts, fmt.Sprintf("%s=%d", k, v))
	}
	f.mu.Unlock()
	serveCount.mu.Lock()
	sb, sh, sd := serveCount.blocks, serveCount.haves, serveCount.dhaves
	serveCount.mu.Unlock()
	hot := ""
	if f.scores != nil {
		if tops := f.scores.topStrings(5); len(tops) > 0 {
			hot = " hot=[" + strings.Join(tops, " ") + "]"
		}
	}
	return fmt.Sprintf("cache_blocks=%d cache_bytes=%d served_blocks=%d served_haves=%d sent_donthaves=%d %s%s", n, used, sb, sh, sd, strings.Join(parts, " "), hot)
}

func envOn(key, def string) bool {
	v := os.Getenv(key)
	if v == "" {
		v = def
	}
	return v == "1"
}

func serveEnabled() bool { return envOn("WANTSNIFF_SERVE_ENABLED", "1") }

func fetchEnabled() bool { return envOn("WANTSNIFF_FETCH_ENABLED", "1") }

func gatewayList() []string {
	v := os.Getenv("WANTSNIFF_FETCH_GATEWAYS")
	if v == "" {
		// pinata-only by default: pump content is pinned there at upload and
		// answers in ~40ms warm / ~1s cold-miss, while public fallback gateways
		// cost ~12s each in read timeouts for unfetchable noise. Sequential
		// fallback turned every noise want into a ~25s worker occupation and
		// starved pump validation to death (live: 37/44 sighted mint metadata
		// never validated despite being fetchable in 40ms).
		return []string{
			"https://gateway-v3.pinata.cloud/ipfs/{cid}?format=raw",
		}
	}
	return strings.Split(v, ",")
}

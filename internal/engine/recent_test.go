package engine

import (
	"bytes"
	"context"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRecentBypassesBothDownloads(t *testing.T) {
	p := testPool()
	p.copycat.hotTTL = 30 * time.Second
	b := dag.NewRawNode([]byte("verified"))
	run := func(f *flight) {
		f.blocks = []blocks.Block{b}
		f.bytes.Store(int64(len(b.RawData())))
	}
	f, _ := p.launch(b.Cid(), "warm", false, run)
	<-f.done
	again, state := p.launch(b.Cid(), "speculative", false, run)
	if again != f || state != "recent" {
		t.Fatal(state)
	}
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unneeded Kubo request") }))
	defer up.Close()
	g, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) { return p.start(c, true, hot, run) })
	r := g.fetch(t.Context(), b.Cid())
	if r.winner != "cache" || !bytes.Equal(r.data, b.RawData()) {
		t.Fatal(r.winner)
	}
	if p.lookup(b.Cid(), time.Now().Add(time.Minute)) != nil || p.retained != 0 {
		t.Fatal("stale entry")
	}
}
func TestRecentBounds(t *testing.T) {
	p := testPool()
	p.copycat.hotEntries = 256
	p.copycat.hotBytes = 32 << 20
	now := time.Now()
	for i := range 310 {
		b := dag.NewRawNode([]byte{byte(i), byte(i >> 8)})
		f := &flight{blocks: []blocks.Block{b}}
		f.bytes.Store(2)
		f.writeErr = context.Canceled
		p.remember(b.Cid(), f, now)
		if p.lookup(b.Cid(), now) != nil {
			t.Fatal("failed write cached")
		}
		f.writeErr = nil
		p.remember(b.Cid(), f, now)
	}
	if len(p.recentHot) != 256 {
		t.Fatal(len(p.recentHot))
	}
	for i := range 10 {
		b := dag.NewRawNode([]byte{byte(i)})
		f := &flight{blocks: []blocks.Block{b}}
		f.bytes.Store(4 << 20)
		p.remember(b.Cid(), f, now)
	}
	if p.retained > 32<<20 || len(p.recentHot) != 8 {
		t.Fatal(p.retained)
	}
}
func TestCopycatCacheSeparatesSpeculative(t *testing.T) {
	p := testPool()
	p.copycat = copycatCacheConfig{hotTTL: time.Minute, lowTTL: time.Second, hotEntries: 2, lowEntries: 1, hotBytes: 1 << 20, lowBytes: 1 << 20}
	now := time.Now()
	hotBlock := dag.NewRawNode([]byte("hot"))
	lowBlock := dag.NewRawNode([]byte("low"))
	hot := &flight{origin: "warm", priority: confirmed, blocks: []blocks.Block{hotBlock}}
	hot.bytes.Store(int64(len(hotBlock.RawData())))
	low := &flight{origin: "speculative", priority: speculative, blocks: []blocks.Block{lowBlock}}
	low.bytes.Store(int64(len(lowBlock.RawData())))
	p.remember(hotBlock.Cid(), hot, now)
	p.remember(lowBlock.Cid(), low, now)
	if len(p.recentHot) != 1 || len(p.recentLow) != 1 {
		t.Fatal(len(p.recentHot), len(p.recentLow))
	}
	w := httptest.NewRecorder()
	p.obs.handler.ServeHTTP(w, httptest.NewRequest("GET", "/v1/metrics", nil))
	metrics := w.Body.String()
	for _, want := range []string{`copycat_entries{tier="hot"} 1`, `copycat_entries{tier="speculative"} 1`, `copycat_bytes{tier="hot"} 3`} {
		if !strings.Contains(metrics, want) {
			t.Fatal(want, metrics)
		}
	}
	later := now.Add(2 * time.Second)
	if p.lookup(lowBlock.Cid(), later) != nil || len(p.recentLow) != 0 {
		t.Fatal("speculative entry did not expire independently")
	}
	if p.lookup(hotBlock.Cid(), later) != hot {
		t.Fatal("copycat entry expired with speculative tier")
	}
	promotedBlock := dag.NewRawNode([]byte("promoted"))
	promoted := &flight{origin: "speculative", priority: confirmed, blocks: []blocks.Block{promotedBlock}}
	promoted.bytes.Store(int64(len(promotedBlock.RawData())))
	p.remember(promotedBlock.Cid(), promoted, now)
	if len(p.recentHot) != 2 || len(p.recentLow) != 0 {
		t.Fatal("promoted speculative flight not retained as copycat")
	}
}

func TestCopycatHitRenewsOnlyProvenHotEntries(t *testing.T) {
	p := testPool()
	p.copycat.hotTTL = 10 * time.Second
	now := time.Now()
	b := dag.NewRawNode([]byte("renewed"))
	f := &flight{origin: "warm", priority: confirmed, blocks: []blocks.Block{b}}
	f.bytes.Store(int64(len(b.RawData())))
	p.remember(b.Cid(), f, now)
	if hit, state := p.lookupTier(b.Cid(), now.Add(9*time.Second), true); hit != f || state != "recent_hot" {
		t.Fatal(state)
	}
	if hit := p.lookup(b.Cid(), now.Add(15*time.Second)); hit != f {
		t.Fatal("proven hit did not renew copycat entry")
	}

	p = testPool()
	p.copycat.hotTTL = 10 * time.Second
	p.remember(b.Cid(), f, now)
	if hit, state := p.lookupTier(b.Cid(), now.Add(9*time.Second), false); hit != f || state != "recent_hot" {
		t.Fatal(state)
	}
	if hit := p.lookup(b.Cid(), now.Add(11*time.Second)); hit != nil {
		t.Fatal("speculative hit renewed copycat entry")
	}
}

func TestCopycatProvenHitPromotesSpeculativeEntry(t *testing.T) {
	p := testPool()
	p.copycat = copycatCacheConfig{hotTTL: time.Minute, lowTTL: 10 * time.Second, hotEntries: 2, lowEntries: 2, hotBytes: 1 << 20, lowBytes: 1 << 20}
	now := time.Now()
	b := dag.NewRawNode([]byte("promote-on-hit"))
	f := &flight{origin: "speculative", priority: speculative, blocks: []blocks.Block{b}}
	f.bytes.Store(int64(len(b.RawData())))
	p.remember(b.Cid(), f, now)
	run := func(*flight) { t.Error("cache hit started a new download") }
	if hit, state := p.launch(b.Cid(), "warm", false, run); hit != f || state != "recent" {
		t.Fatal(state)
	}
	if len(p.recentHot) != 1 || len(p.recentLow) != 0 || p.retainedHot != f.bytes.Load() || p.retainedLow != 0 {
		t.Fatal(len(p.recentHot), len(p.recentLow), p.retainedHot, p.retainedLow)
	}
	if hit := p.lookup(b.Cid(), now.Add(20*time.Second)); hit != f {
		t.Fatal("promoted speculative entry did not receive hot TTL")
	}
}

func TestCopycatCacheMarksConfirmedJoin(t *testing.T) {
	p := testPool()
	b := dag.NewRawNode([]byte("confirmed-retry"))
	release := make(chan struct{})
	run := func(f *flight) {
		<-release
		f.blocks = []blocks.Block{b}
		f.bytes.Store(int64(len(b.RawData())))
	}
	f, state := p.launch(b.Cid(), "speculative", false, run)
	if state != "start" {
		t.Fatal(state)
	}
	joined, state := p.launch(b.Cid(), "background", false, run)
	if joined != f || state != "join_speculative" {
		t.Fatal(state)
	}
	close(release)
	<-f.done
	if len(p.recentHot) != 1 || len(p.recentLow) != 0 {
		t.Fatal("chain retry join did not promote completed speculative work to copycat cache")
	}
}

func TestCopycatSkipsFilesOverGatewayLimit(t *testing.T) {
	p := testPool()
	p.copycat.fileLimit = 1 << 20
	oversized := dag.NewRawNode(make([]byte, (1<<20)+1))
	f := &flight{origin: "speculative", priority: speculative, blocks: []blocks.Block{oversized}}
	f.bytes.Store(int64(len(oversized.RawData())))
	p.remember(oversized.Cid(), f, time.Now())
	if p.lookup(oversized.Cid(), time.Now()) != nil {
		t.Fatal("oversized speculative file entered copycat cache")
	}
	preheat := testPool()
	preheat.remember(oversized.Cid(), f, time.Now())
	if preheat.lookup(oversized.Cid(), time.Now()) != f {
		t.Fatal("preheat-only cache applied gateway file limit")
	}

	parts := [][]byte{make([]byte, 256<<10), make([]byte, 256<<10), make([]byte, 256<<10), make([]byte, 256<<10)}
	root, h := fixtureDAG(t, parts...)
	var bs []blocks.Block
	var encoded int64
	for _, b := range h.nodes {
		bs = append(bs, b)
		encoded += int64(len(b.RawData()))
	}
	fit := &flight{origin: "warm", priority: confirmed, blocks: bs}
	fit.bytes.Store(encoded)
	p.remember(root.Cid(), fit, time.Now())
	if p.lookup(root.Cid(), time.Now()) != fit {
		t.Fatal("file at decoded gateway limit was rejected by encoded size")
	}
}

func TestCopycatAllowsLargeFileWithinGatewayLimit(t *testing.T) {
	p := testPool()
	p.copycat.fileLimit = 8 << 20
	p.copycat.hotBytes = 16 << 20
	parts := make([][]byte, 16)
	for i := range parts {
		parts[i] = make([]byte, 256<<10)
		parts[i][0] = byte(i)
	}
	root, h := fixtureDAG(t, parts...)
	var bs []blocks.Block
	var encoded int64
	for _, b := range h.nodes {
		bs = append(bs, b)
		encoded += int64(len(b.RawData()))
	}
	if encoded <= maxBytes {
		t.Fatal("fixture does not exercise the former encoded-size hard cap")
	}
	f := &flight{origin: "warm", priority: confirmed, blocks: bs}
	f.bytes.Store(encoded)
	p.remember(root.Cid(), f, time.Now())
	if p.lookup(root.Cid(), time.Now()) != f {
		t.Fatal("4MiB decoded file within 8MiB gateway limit was rejected by encoded size")
	}
}

func TestCopycatConfigFromEnv(t *testing.T) {
	if defaultCopycatCacheConfig().lowTTL != 60*time.Second {
		t.Fatal(defaultCopycatCacheConfig().lowTTL)
	}
	t.Setenv("ENGINE_COPYCAT_TTL_SECONDS", "301")
	t.Setenv("ENGINE_COPYCAT_ENTRIES", "513")
	t.Setenv("ENGINE_COPYCAT_MAX_MB", "65")
	t.Setenv("ENGINE_SPECULATIVE_CACHE_TTL_SECONDS", "31")
	t.Setenv("GATEWAY_COPYCAT_TTL_SECONDS", "302")
	cfg, err := copycatConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.hotTTL != 301*time.Second || cfg.hotEntries != 513 || cfg.hotBytes != 65<<20 || cfg.lowTTL != 31*time.Second || cfg.gatewayTTL != 302*time.Second {
		t.Fatal(cfg)
	}
	t.Setenv("ENGINE_COPYCAT_TTL_SECONDS", "0")
	if _, err = copycatConfigFromEnv(); err == nil {
		t.Fatal("invalid TTL accepted")
	}
}

func TestVerifiedHTTPHitRenewsGatewayCache(t *testing.T) {
	b := dag.NewRawNode([]byte("gateway-renewed"))
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer up.Close()
	g, err := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	if err != nil {
		t.Fatal(err)
	}
	g.copycat.gatewayTTL = 30 * time.Second
	now := time.Now()
	g.keepFile(b.Cid(), readResult{gatewayReply: gatewayReply{data: []byte("abcd"), status: 200}, winner: "filebase"}, now)
	if got := g.cachedFile(b.Cid(), now.Add(29*time.Second)); string(got) != "abcd" {
		t.Fatal("cached response missing before expiry")
	}
	if got := g.cachedFile(b.Cid(), now.Add(35*time.Second)); string(got) != "abcd" {
		t.Fatal("gateway cache hit did not renew expiry")
	}
}

func TestWarmEvidenceProbe(t *testing.T) {
	now := time.Now()
	activeCID := dag.NewRawNode([]byte("warm-active")).Cid()
	recentCID := dag.NewRawNode([]byte("warm-recent")).Cid()
	expiredCID := dag.NewRawNode([]byte("warm-expired")).Cid()
	missingCID := dag.NewRawNode([]byte("warm-missing")).Cid()
	p := &flights{
		active: map[cid.Cid]*flight{activeCID: &flight{}},
		recentHot: []recentFlight{
			{key: recentCID, task: &flight{}, expiry: now.Add(time.Minute)},
			{key: expiredCID, task: &flight{}, expiry: now.Add(-time.Minute)},
		},
	}
	for c, want := range map[cid.Cid]bool{activeCID: true, recentCID: true, expiredCID: false, missingCID: false} {
		if got := p.warmEvidence(c, now); got != want {
			t.Fatalf("%s got %v want %v", c, got, want)
		}
	}
}

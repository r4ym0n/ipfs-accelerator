package engine

import (
	"bytes"
	"context"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"io"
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

func TestClassicPBRecovery(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("ab"), []byte("cd"))
	root = dag.NodeWithData(root.Data())
	for _, s := range []string{"ab", "cd"} {
		if err := root.AddNodeLink("", dag.NodeWithData(unixfs.FilePBData([]byte(s), 2))); err != nil {
			t.Fatal(err)
		}
	}
	f := new(flight)
	f.noteBlock(root)
	p := f.planFile(root.Cid(), 4)
	if p == nil || !p.verify([]byte("abcd")) || p.verify([]byte("abce")) {
		t.Fatal("bad PB verification")
	}
	fb := newFallback()
	fb.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("abcd"))}, nil
	})
	bs, e := f.recoverFlat(t.Context(), fb, root.Cid(), 4, func(b blocks.Block) error {
		got, _ := b.Cid().Prefix().Sum(b.RawData())
		if !got.Equals(b.Cid()) {
			t.Fatal("unverified leaf")
		}
		return nil
	})
	if e != nil || len(bs) != 3 {
		t.Fatal(e, len(bs))
	}
	body, e := fileBytes(root.Cid(), bs)
	if e != nil || string(body) != "abcd" {
		t.Fatal(e)
	}
}
func TestQueuedFallback(t *testing.T) {
	f := newFallback()
	b := dag.NewRawNode([]byte("ok"))
	f.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("ok"))}, nil
	})
	f.slots <- struct{}{}
	f.slots <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, s := f.readQueued(ctx, b.Cid(), nil, time.Second); s != "canceled" {
		t.Fatal(s)
	}
	if _, s := f.readQueued(t.Context(), b.Cid(), nil, time.Millisecond); s != "busy" {
		t.Fatal(s)
	}
	time.AfterFunc(10*time.Millisecond, func() { <-f.slots })
	if _, s := f.readQueued(t.Context(), b.Cid(), nil, time.Second); s != "ok" || len(f.slots) != 1 {
		t.Fatal(s)
	}
}

func TestTrustlessRootThenFile(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("ab"), []byte("cd"))
	for _, mode := range []string{"valid", "bad-root", "bad-file", "budget", "limit", "off"} {
		t.Run(mode, func(t *testing.T) {
			f := newFallback()
			f.host = "test.mypinata.cloud"
			f.whole = mode != "off"
			f.wholeLimit = 4
			if mode == "limit" {
				f.wholeLimit = 3
			}
			calls, charges := 0, 0
			f.reserve = func(context.Context) bool { charges++; return mode != "budget" || charges < 2 }
			f.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if len(f.slots) != 1 {
					t.Fatal("duplicate slot")
				}
				var data []byte
				if calls == 1 {
					if r.URL.RawQuery != "format=raw" {
						t.Fatal("raw root missing")
					}
					data = root.RawData()
					if mode == "bad-root" {
						data = []byte("wrong")
					}
				} else {
					if r.URL.RawQuery != "" {
						t.Fatal("expected file")
					}
					data = []byte("abcd")
					if mode == "bad-file" {
						data[0] = 'x'
					}
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(data))}, nil
			})
			out, why := f.get(t.Context(), root.Cid())
			if mode == "valid" {
				if string(out) != "abcd" || why != "root_and_file_verified" {
					t.Fatal(why)
				}
			} else if out != nil {
				t.Fatal("unexpected unverified response")
			}
			if mode == "budget" && (charges != 2 || why != "budget") {
				t.Fatal("budget not enforced")
			}
			if mode != "valid" && mode != "bad-file" && calls != 1 {
				t.Fatal("unnecessary request")
			}
			if len(f.slots) != 0 {
				t.Fatal("slot leaked")
			}
		})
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
	g.keepFile(b.Cid(), readResult{gatewayReply: gatewayReply{data: []byte("abcd"), status: 200}, winner: "pinata"}, now)
	if got := g.cachedFile(b.Cid(), now.Add(29*time.Second)); string(got) != "abcd" {
		t.Fatal("cached response missing before expiry")
	}
	if got := g.cachedFile(b.Cid(), now.Add(35*time.Second)); string(got) != "abcd" {
		t.Fatal("gateway cache hit did not renew expiry")
	}
}

func TestVerifiedHTTPReuse(t *testing.T) {
	root, _ := fixtureDAG(t, []byte("ab"), []byte("cd"))
	f := &flight{started: time.Now(), done: make(chan struct{})}
	f.noteBlock(root)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	g, _ := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_demand" })
	g.copycat.gatewayTTL = 30 * time.Second
	g.fallback = newFallback()
	g.fallback.whole = true
	g.fallback.delay = time.Millisecond
	g.fallback.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("abcd"))}, nil
	})
	for _, winner := range []string{"filebase", "cache"} {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+root.Cid().String(), nil))
		if w.Code != 200 || w.Body.String() != "abcd" || w.Header().Get("X-Accelerator-Winner") != winner {
			t.Fatal(w.Code, w.Header())
		}
	}
	if g.cachedFile(root.Cid(), time.Now().Add(time.Minute)) != nil {
		t.Fatal("expired")
	}
	g.keepFile(root.Cid(), readResult{gatewayReply: gatewayReply{data: []byte("abcd"), status: 200}, winner: "kubo"}, time.Now())
	if g.cachedFile(root.Cid(), time.Now()) != nil {
		t.Fatal("unverified Kubo response cached")
	}
}

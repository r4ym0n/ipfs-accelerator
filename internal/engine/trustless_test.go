package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
)

func fileFixture(t *testing.T, payload string) (*dag.ProtoNode, blocks.Block) {
	t.Helper()
	leaf := dag.NewRawNode([]byte(payload))
	fs := unixfs.NewFSNode(unixfs.TFile)
	fs.AddBlockSize(uint64(len(leaf.RawData())))
	data, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(data)
	if err = root.AddNodeLink("", leaf); err != nil {
		t.Fatal(err)
	}
	return root, leaf
}

func testWarmHTTP(server *httptest.Server) *warmHTTPRace {
	return &warmHTTPRace{enabled: true, client: server.Client(), kubo: server.Client(), kuboBase: server.URL,
		upstreams: map[string]string{}, fallbacks: []string{server.URL}}
}

func TestWarmHTTPRawCandidate(t *testing.T) {
	b := dag.NewRawNode([]byte("raw-image"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ipfs/"+b.Cid().String() || r.URL.RawQuery != "" {
			t.Error(r.URL.String())
		}
		_, _ = w.Write(b.RawData())
	}))
	defer srv.Close()
	bs, lane, err := testWarmHTTP(srv).fetch(context.Background(), b.Cid(), len(b.RawData()), "")
	if err != nil || lane != "fallback-0-raw" || len(bs) != 1 || !bs[0].Cid().Equals(b.Cid()) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestWarmHTTPCarCandidate(t *testing.T) {
	root, leaf := fileFixture(t, "car-image")
	fixture := frame(t, root.Cid(), root, leaf)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ipfs/"+root.Cid().String() || r.URL.Query().Get("format") != "car" || r.URL.Query().Get("dag-scope") != "all" {
			t.Error(r.URL.String())
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	bs, lane, err := testWarmHTTP(srv).fetch(context.Background(), root.Cid(), maxBytes, "")
	if err != nil || lane != "fallback-0-car" || len(bs) != 2 {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestWarmHTTPReaddCandidate(t *testing.T) {
	root, leaf := fileFixture(t, "unit-test")
	var mu sync.Mutex
	store := map[string]blocks.Block{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/ipfs/"+root.Cid().String():
			_, _ = w.Write([]byte("unit-test"))
		case r.URL.Path == "/api/v0/add":
			if r.URL.Query().Get("only-hash") != "true" {
				mu.Lock()
				store[root.Cid().String()] = root
				store[leaf.Cid().String()] = leaf
				mu.Unlock()
			}
			_, _ = fmt.Fprintf(w, "{\"Hash\":%q}\n", root.Cid().String())
		case r.URL.Path == "/api/v0/block/get":
			mu.Lock()
			b := store[r.URL.Query().Get("arg")]
			mu.Unlock()
			if b == nil {
				http.Error(w, "missing", 404)
				return
			}
			_, _ = w.Write(b.RawData())
		default:
			http.Error(w, "unexpected", 404)
		}
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	bs, lane, err := tr.fetch(context.Background(), root.Cid(), maxBytes, "pump")
	if err != nil || lane != "upstream-readd" || len(bs) != 2 {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestRaceTransportsUsesHTTPWhenBitswapStalls(t *testing.T) {
	b := dag.NewRawNode([]byte("fast-http"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(b.RawData()) }))
	defer srv.Close()
	published := 0
	bit := func(ctx context.Context, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(time.Second):
			return nil, "", errors.New("slow bitswap")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	bs, peer, err := raceTransports(ctx, testWarmHTTP(srv), "", b.Cid(), len(b.RawData()), bit,
		func(blocks.Block) error { published++; return nil })
	if err != nil || peer != "http:fallback-0-raw" || len(bs) != 1 || published != 1 {
		t.Fatalf("%v %s %d published=%d", err, peer, len(bs), published)
	}
}

func TestWarmHTTPRejectsBadHash(t *testing.T) {
	b := dag.NewRawNode([]byte("expected"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("wrong")) }))
	defer srv.Close()
	if bs, _, err := testWarmHTTP(srv).fetch(context.Background(), b.Cid(), len(b.RawData()), ""); err == nil || len(bs) != 0 {
		t.Fatal("accepted wrong bytes")
	}
}

func TestTaskUpstreamValidation(t *testing.T) {
	p := testPool()
	key := dag.NewRawNode([]byte("upstream")).Cid()
	run := func(f *flight) { f.count = 1 }
	handler := p.tasks(func(downloadSpec) func(*flight) { return run }, maxBytes)
	for _, upstream := range []string{"pump", "flap"} {
		w := httptest.NewRecorder()
		body := fmt.Sprintf(`{"cid":%q,"kind":"image","source":"solana","priority":"confirmed","upstream":%q}`, key.String(), upstream)
		handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(body)))
		if w.Code != 200 {
			t.Fatal(upstream, w.Code)
		}
	}
	w := httptest.NewRecorder()
	body := fmt.Sprintf(`{"cid":%q,"kind":"metadata","source":"platform","priority":"speculative","upstream":"flap"}`, key.String())
	handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(body)))
	if w.Code != 200 {
		t.Fatal("platform upstream", w.Code)
	}
	for _, body := range []string{
		fmt.Sprintf(`{"cid":%q,"kind":"image","source":"solana","priority":"confirmed","upstream":"https://evil.example"}`, key.String()),
		fmt.Sprintf(`{"cid":%q,"kind":"image","source":"ipni","priority":"speculative","upstream":"pump"}`, key.String()),
	} {
		w := httptest.NewRecorder()
		handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}

func TestWarmHTTPRaceConfigFromEnv(t *testing.T) {
	t.Setenv("IPFS_FALLBACK_GATEWAYS", "https://one.example,https://two.example,https://one.example")
	t.Setenv("ENGINE_PUMP_GATEWAY", "https://pump.example")
	t.Setenv("ENGINE_FLAP_GATEWAY", "")
	r, err := warmHTTPRaceFromEnv(http.DefaultClient, "http://127.0.0.1:5001")
	if err != nil {
		t.Fatal(err)
	}
	if len(r.fallbacks) != 2 || r.upstreams["pump"] != "https://pump.example" {
		t.Fatal(r.fallbacks, r.upstreams)
	}
	if _, ok := r.upstreams["flap"]; ok {
		t.Fatal("empty upstream not disabled")
	}
	t.Setenv("IPFS_FALLBACK_GATEWAYS", "")
	r, err = warmHTTPRaceFromEnv(http.DefaultClient, "http://127.0.0.1:5001")
	if err != nil || len(r.fallbacks) != 0 {
		t.Fatal(err, r.fallbacks)
	}
	t.Setenv("IPFS_FALLBACK_GATEWAYS", "http://user@example.invalid")
	if _, err = warmHTTPRaceFromEnv(http.DefaultClient, "http://127.0.0.1:5001"); err == nil {
		t.Fatal("accepted invalid gateway")
	}
}

func TestWarmHTTPCandidateModes(t *testing.T) {
	root, _ := fileFixture(t, "modes")
	raw := dag.NewRawNode([]byte("raw"))
	tr := &warmHTTPRace{upstreams: map[string]string{"pump": "https://pump.example"}, fallbacks: []string{"https://fallback.example"}}
	got := tr.candidates(root.Cid(), "pump")
	if len(got) != 2 || got[0].mode != "readd" || got[1].mode != "car" {
		t.Fatal(got)
	}
	got = tr.candidates(raw.Cid(), "pump")
	if len(got) != 2 || got[0].mode != "raw" || got[1].mode != "raw" {
		t.Fatal(got)
	}
}

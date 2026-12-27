package engine

import (
	"context"
	"encoding/json"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDemandHTTPRaceHonorsFallbackOptOut(t *testing.T) {
	race := &warmHTTPRace{upstreams: map[string]string{"pump": "https://pump.example"}, fallbacks: []string{"https://fallback.example"}}
	limited := demandHTTPRace(race, false)
	if limited == race || len(limited.fallbacks) != 0 || limited.upstreams["pump"] == "" || len(race.fallbacks) != 1 {
		t.Fatal(limited, race)
	}
	if demandHTTPRace(race, true) != race {
		t.Fatal("opt-in race copied")
	}
}

func TestRPCBoundaries(t *testing.T) {
	for _, addr := range []string{"http://example.com:5001", "http://0.0.0.0:5001", "unix://relative", "http://127.0.0.1:5001/other"} {
		if _, err := Handler(nil, addr); err == nil {
			t.Errorf("unexpected target %s", addr)
		}
	}
	h, err := Handler(nil, "unix:///test/node.sock")
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"api":"unix:///other.sock","limit":1,"cid":"wrong"}`, `{"api":"unix:///test/node.sock","limit":1,"cid":"wrong"}`, strings.Repeat("a", 3000)} {
		r := httptest.NewRequest("POST", "/v1/warm", strings.NewReader(body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}

func TestWantSignalsEndpointDefaultsEmpty(t *testing.T) {
	h, err := Handler(nil, "unix:///test/node.sock")
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/v1/want-signals?wait_ms=1&limit=999", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	var row struct {
		Enabled bool             `json:"enabled"`
		Signals []map[string]any `json:"signals"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &row); err != nil || row.Enabled || len(row.Signals) != 0 {
		t.Fatalf("bad wantfeed response %s err=%v", w.Body.String(), err)
	}
}

func TestPreheatIgnoresGatewayFileLimit(t *testing.T) {
	t.Setenv("GATEWAY_MAX_FILE_MB", "bad")
	if _, _, err := Handlers(nil, "unix:///test/kubo.sock", ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Handlers(nil, "unix:///test/kubo.sock", "http://127.0.0.1:8080"); err == nil {
		t.Fatal("gateway mode accepted invalid file limit")
	}
}

func TestFlights(t *testing.T) {
	p := flights{active: map[cid.Cid]*flight{}}
	release := make(chan struct{})
	defer close(release)
	run := func(f *flight) { <-release }
	key := func(i byte) cid.Cid { return dag.NewRawNode([]byte{i}).Cid() }
	f, state := p.start(key(0), false, false, run)
	if state != "start" {
		t.Fatal(state)
	}
	for i := 1; i < 8; i++ {
		p.start(key(byte(i)), false, false, run)
	}
	if _, s := p.start(key(8), false, false, run); s != "busy" {
		t.Fatal(s)
	}
	for i := 8; i < 10; i++ {
		if _, s := p.start(key(byte(i)), true, false, run); s != "start" {
			t.Fatal(s)
		}
	}
	if _, s := p.start(key(10), true, false, run); s != "busy" {
		t.Fatal(s)
	}
	if _, s := p.start(key(10), true, true, run); s != "local_root" {
		t.Fatal(s)
	}
	for range 32 {
		if same, s := p.start(key(0), true, true, run); s != "join_warm" || same != f {
			t.Fatal(s)
		}
		if _, s := p.start(key(8), true, false, run); s != "join_demand" {
			t.Fatal(s)
		}
	}
}
func TestFlightEviction(t *testing.T) {
	p := flights{active: map[cid.Cid]*flight{}}
	c := dag.NewRawNode([]byte("one")).Cid()
	for range 2 {
		f, s := p.start(c, true, false, func(f *flight) { f.err = context.DeadlineExceeded })
		if s != "start" {
			t.Fatal(s)
		}
		<-f.done
		if f.err != context.DeadlineExceeded {
			t.Fatal(f.err)
		}
	}
}

func TestLogoRoot(t *testing.T) {
	ref := dag.NewRawNode([]byte("img")).Cid()
	for _, prefix := range []string{"ipfs://", "https://example.org/ipfs/", "/ipfs/", ""} {
		body := []byte(`{"image":"` + prefix + ref.String() + `"}`)
		for _, b := range []blocks.Block{dag.NewRawNode(body), dag.NodeWithData(unixfs.FilePBData(body, uint64(len(body))))} {
			if !logoRoot(b).Equals(ref) {
				t.Fatal("missing image")
			}
		}
	}
	for _, bad := range []string{"ipfs://" + ref.String() + "/other", "/ipfs/" + ref.String() + "/other", "file:///tmp", "https://example.org/logo.png", "not-a-cid"} {
		if logoRoot(dag.NewRawNode([]byte(`{"image":"` + bad + `"}`))).Defined() {
			t.Fatal(bad)
		}
	}
}

func TestDocker0Endpoint(t *testing.T) {
	t.Setenv("IPFS_ALLOW_DOCKER0", "0")
	if localKuboHost("172.17.0.1") {
		t.Fatal("docker0 enabled by default")
	}
	t.Setenv("IPFS_ALLOW_DOCKER0", "1")
	for _, ip := range []string{"0.0.0.0", "169.254.169.254", "example.org", "203.0.113.1"} {
		if localKuboHost(ip) {
			t.Fatalf("accepted %s", ip)
		}
	}
	if !localKuboHost("127.0.0.1") {
		t.Fatal("loopback rejected")
	}
}

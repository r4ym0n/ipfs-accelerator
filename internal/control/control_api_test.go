package control

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type fakeMetrics string

func (f fakeMetrics) Metrics(context.Context) ([]byte, error) { return []byte(f), nil }

func TestControlAPIEndpoints(t *testing.T) {
	store, err := OpenStore(t.TempDir()+"/state.sqlite", 10, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cand := Candidate{Chain: "solana", Token: "mint", Key: "mint", Source: "pumpdev", SeenMS: nowMS() - 10}
	ready := int64(12)
	if err := store.ImageDone("img:mint", "ok", testImageCID, 123, "", "ipfs://"+testImageCID); err != nil {
		t.Fatal(err)
	}
	if err := store.TokenDone(cand, "img:mint", "ok", testImageCID, "ipfs://"+testImageCID, testMetaCID, "ok", &ready); err != nil {
		t.Fatal(err)
	}
	if err := store.Incr("candidates_seen", 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Incr("feed_events_solana_pumpdev", 3); err != nil {
		t.Fatal(err)
	}
	queue := make(chan Candidate, 4)
	api := &ControlAPI{Store: store, Queue: queue, Started: time.Now().Add(-time.Second), PublicGateway: "http://gw",
		SourceNames: []string{"pumpdev"}, SourceStatus: NewSourceStatus(), Sources: map[string]bool{"solana": true, "solana_ws": true},
		Engine: fakeMetrics("engine_metric 1\n")}
	server := httptest.NewServer(api.Handler())
	defer server.Close()

	response, err := http.Get(server.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	var health map[string]any
	if err := json.NewDecoder(response.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if health["ok"] != true || health["candidates"].(float64) != 0 {
		t.Fatalf("health=%v", health)
	}
	sources, _ := health["sources"].(map[string]any)
	if sources["solana"] != true || len(sources["running"].([]any)) != 1 {
		t.Fatalf("sources=%v", sources)
	}

	response, err = http.Get(server.URL + "/tokens/solana/mint")
	if err != nil {
		t.Fatal(err)
	}
	var token map[string]any
	if err := json.NewDecoder(response.Body).Decode(&token); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if token["image_key"] != "img:mint" || token["gateway_url"] != "http://gw/ipfs/"+testImageCID || token["ready_ms"].(float64) != 12 {
		t.Fatalf("token=%v", token)
	}

	response, err = http.Get(server.URL + "/images?limit=1")
	if err != nil {
		t.Fatal(err)
	}
	var images struct {
		Images []map[string]any `json:"images"`
	}
	if err := json.NewDecoder(response.Body).Decode(&images); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if len(images.Images) != 1 || images.Images[0]["image_key"] != "img:mint" {
		t.Fatalf("images=%v", images)
	}

	response, err = http.Get(server.URL + "/metrics/prometheus")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	text := string(raw)
	for _, want := range []string{"engine_metric 1", "ipfs_fetchd_candidates_seen_total 2", `ipfs_fetchd_feed_events_total{chain="solana",source="pumpdev"} 3`} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics missing %q:\n%s", want, text)
		}
	}
}

func TestSourceRaceAndLatency(t *testing.T) {
	rows := sourceRace(map[string]int64{"token_first_a": 2, "token_dup_a": 4, "token_dup_lag_ms_a": 100})
	if rows["a"]["first"] != 2 || rows["a"]["dup"] != 4 || rows["a"]["avg_lag_ms"] != 25 {
		t.Fatalf("rows=%v", rows)
	}
	tracker := NewLatencyTracker(3)
	tracker.Add("x", 5)
	tracker.Add("x", 1)
	tracker.Add("x", 9)
	tracker.Add("x", 7)
	summary := tracker.Summary()["x"]
	if summary.N != 3 || summary.P50 != 7 {
		t.Fatalf("summary=%+v", summary)
	}
}

func TestStartRuntimePrivateAPIWithoutSources(t *testing.T) {
	config := DefaultRuntimeConfig()
	config.AcceleratorSocket = t.TempDir() + "/engine.sock"
	config.StatePath = t.TempDir() + "/state.sqlite"
	config.Port = 0
	config.EnableSolana = false
	config.EnableBSC = false
	config.EarlyWSRoots = false
	runtime, err := StartRuntime(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	response, err := http.Get(runtime.APIURL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	var health map[string]any
	if err := json.NewDecoder(response.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if health["ok"] != true || health["queue"].(float64) != 0 {
		t.Fatalf("health=%v", health)
	}
}

package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func flapWSLog(token string) map[string]any {
	return map[string]any{
		"address": FlapPortal, "topics": []any{FlapTopic0},
		"transactionHash": "0xabc", "logIndex": "0x2", "data": flapTestData(token),
	}
}

func TestAdmitBSCNormalization(t *testing.T) {
	store, err := OpenStore(t.TempDir()+"/state.sqlite", 100, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	queue := make(chan Candidate, 10)
	sink := CandidateSink{Store: store, Queue: queue}
	token := "0x000000000000000000000000000000000000ABCD"
	cand := &Candidate{Source: "bsc-flap-event", Chain: "bsc", Token: token, Key: token,
		MetadataRef: "ipfs://" + testMetaCID, ImageRef: "ipfs://" + testImageCID, Symbol: "SYM"}
	if !AdmitBSC(sink, nil, "bsc-flap-ws", cand) {
		t.Fatal("candidate rejected")
	}
	got := waitQueued(t, queue)
	if got.Token != strings.ToLower(token) || got.EventKey != strings.ToLower(token) || got.Symbol != "" ||
		got.MetadataRef != "ipfs://"+testMetaCID || got.ImageRef != "ipfs://"+testImageCID {
		t.Fatalf("normalized=%+v", got)
	}
	var counter int64
	if err := store.db.QueryRow(`select value from counters where key='feed_events_bsc_bsc-flap-ws'`).Scan(&counter); err != nil || counter != 1 {
		t.Fatalf("counter=%d err=%v", counter, err)
	}
}

func TestAdmitBSCShrineImageOnlyHint(t *testing.T) {
	var offered atomic.Int32
	store, err := OpenStore(t.TempDir()+"/state.sqlite", 100, Hooks{OfferImage: func(Candidate) bool {
		offered.Add(1)
		return true
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	queue := make(chan Candidate, 10)
	sink := CandidateSink{Store: store, Queue: queue}
	cand := &Candidate{Source: "shrine-bnb", Chain: "bsc", Token: "0x000000000000000000000000000000000000abcd",
		ImageRef: "ipfs://" + testImageCID}
	if AdmitBSC(sink, nil, "shrine-bnb", cand) {
		t.Fatal("image-only Shrine hint admitted as authoritative")
	}
	if offered.Load() != 1 || len(queue) != 0 {
		t.Fatalf("offered=%d queue=%d", offered.Load(), len(queue))
	}
}

func TestBSCFlapWSSourceListen(t *testing.T) {
	token := "0x000000000000000000000000000000000000abcd"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testWSUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var req map[string]any
		if err := conn.ReadJSON(&req); err != nil {
			return
		}
		writeServerJSON(t, conn, map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": "0x38"})
		if err := conn.ReadJSON(&req); err != nil {
			return
		}
		writeServerJSON(t, conn, map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": "sub1"})
		writeServerJSON(t, conn, map[string]any{"method": "eth_subscription", "params": map[string]any{
			"subscription": "sub1", "result": flapWSLog(token),
		}})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	sink, queue, _ := newTestSink(t)
	source := &BSCFlapWSSource{Name: "bsc-flap-ws", URL: wsTestURL(server), Sink: sink, StallTimeout: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = source.Listen(ctx) }()
	cand := waitQueued(t, queue)
	cancel()
	wg.Wait()
	if cand.Token != token || cand.MetadataRef != "ipfs://"+testMetaCID || cand.Source != "bsc-flap" {
		t.Fatalf("candidate=%+v", cand)
	}
}

func TestBSCFlapRPCSourceListen(t *testing.T) {
	token := "0x000000000000000000000000000000000000abcd"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string           `json:"method"`
			Params []map[string]any `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var result any
		switch req.Method {
		case "eth_chainId":
			result = "0x38"
		case "eth_blockNumber":
			result = "0x64"
		case "eth_getLogs":
			result = []any{flapWSLog(token)}
		default:
			result = nil
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": result})
	}))
	defer server.Close()

	sink, queue, _ := newTestSink(t)
	source := &BSCFlapRPCSource{Name: "bsc-flap-rpc", RPCURL: server.URL, Sink: sink, Lookback: 20}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = source.Listen(ctx) }()
	cand := waitQueued(t, queue)
	cancel()
	wg.Wait()
	if cand.Token != token || cand.MetadataRef != "ipfs://"+testMetaCID {
		t.Fatalf("candidate=%+v", cand)
	}
}

func TestShrineBNBSourceListen(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testWSUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		writeServerJSON(t, conn, map[string]any{
			"type": "new_launch", "protocol": "FLAP", "token": "0x000000000000000000000000000000000000abcd",
			"symbol": "SBAK", "txHash": "0xf818", "timestamp": 1796972618, "meta": testMetaCID,
			"image": "ipfs://" + testImageCID,
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	sink, queue, _ := newTestSink(t)
	source := &ShrineBNBSource{Name: "shrine-bnb", URL: wsTestURL(server), Sink: sink}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = source.Listen(ctx) }()
	cand := waitQueued(t, queue)
	cancel()
	wg.Wait()
	if cand.Source != "shrine-bnb" || cand.MetadataRef != "ipfs://"+testMetaCID || cand.UpstreamGateway != FlapGateway {
		t.Fatalf("candidate=%+v", cand)
	}
}

func TestFourMemePoll(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"list": []any{
			map[string]any{"address": "0x000000000000000000000000000000000000abcd", "imgUrl": "/a/b.png"},
		}}})
	}))
	defer server.Close()
	sink, queue, _ := newTestSink(t)
	source := &FourMemeSource{Name: "fourmeme", Sink: sink, APIBase: server.URL}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _, _ = source.Poll(ctx) }()
	cand := waitQueued(t, queue)
	cancel()
	wg.Wait()
	if cand.Source != "fourmeme" || cand.ImageRef != FourMemeCDN+"a/b.png" {
		t.Fatalf("candidate=%+v", cand)
	}
}

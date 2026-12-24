package control

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mr-tron/base58"
)

var testWSUpgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

func wsTestURL(server *httptest.Server) string {
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func newTestSink(t *testing.T) (CandidateSink, chan Candidate, *Store) {
	t.Helper()
	store, err := OpenStore(t.TempDir()+"/control.sqlite", 100, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	queue := make(chan Candidate, 10)
	return CandidateSink{Store: store, Queue: queue}, queue, store
}

func waitQueued(t *testing.T, queue chan Candidate) Candidate {
	t.Helper()
	select {
	case cand := <-queue:
		return cand
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for candidate")
		return Candidate{}
	}
}

func writeServerJSON(t *testing.T, conn *websocket.Conn, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Fatal(err)
	}
}

func TestPumpPortalSourceListen(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testWSUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var sub map[string]any
		if err := conn.ReadJSON(&sub); err != nil || sub["method"] != "subscribeNewToken" {
			return
		}
		writeServerJSON(t, conn, map[string]any{
			"txType": "create", "mint": "11111111111111111111111111111111",
			"uri": "ipfs://" + testMetaCID, "image": "ipfs://" + testImageCID,
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	sink, queue, _ := newTestSink(t)
	source := &PumpPortalSource{Name: "pumpportal-ws", URL: wsTestURL(server), Sink: sink}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = source.Listen(ctx) }()
	cand := waitQueued(t, queue)
	cancel()
	wg.Wait()
	if cand.Chain != "solana" || cand.MetadataRef != "ipfs://"+testMetaCID || cand.UpstreamGateway != PumpGateway {
		t.Fatalf("candidate=%+v", cand)
	}
}

func pumpLogsPayload(uri string) (mint string, encoded string) {
	mintRaw := make([]byte, 32)
	for i := range mintRaw {
		mintRaw[i] = byte(i + 1)
	}
	field := func(s string) []byte {
		raw := []byte(s)
		out := make([]byte, 4, 4+len(raw))
		binary.LittleEndian.PutUint32(out, uint32(len(raw)))
		return append(out, raw...)
	}
	payload := append([]byte(nil), pumpCreateDisc[:8]...)
	payload = append(payload, field("Name")...)
	payload = append(payload, field("SYM")...)
	payload = append(payload, field(uri)...)
	payload = append(payload, mintRaw...)
	return base58.Encode(mintRaw), base64.StdEncoding.EncodeToString(payload)
}

func TestSolanaLogsSourceListen(t *testing.T) {
	mint, encoded := pumpLogsPayload("https://example.test/meta.json")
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
		writeServerJSON(t, conn, map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": 42})
		writeServerJSON(t, conn, map[string]any{
			"jsonrpc": "2.0", "method": "logsNotification",
			"params": map[string]any{"subscription": 42, "result": map[string]any{"value": map[string]any{
				"signature": "sig", "logs": []string{
					"Program " + PumpProgram + " invoke [1]",
					"Program data: " + encoded,
					"Program " + PumpProgram + " success",
				},
			}}},
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	sink, queue, _ := newTestSink(t)
	source := &SolanaLogsSource{Name: "solana-logs-ws", URL: wsTestURL(server), Sink: sink}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = source.Listen(ctx) }()
	cand := waitQueued(t, queue)
	cancel()
	wg.Wait()
	if cand.Token != mint || cand.MetadataRef != "https://example.test/meta.json" || cand.EventKey != "sig:"+mint {
		t.Fatalf("candidate=%+v mint=%q", cand, mint)
	}
}

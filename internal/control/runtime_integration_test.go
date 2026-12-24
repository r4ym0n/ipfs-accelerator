package control

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func runtimeFakeBackend(t *testing.T) (string, *httptest.Server) {
	t.Helper()
	var blocks sync.Map
	engineMux := http.NewServeMux()
	engineMux.HandleFunc("/v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		var req map[string]string
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		body := pngBody
		if req["kind"] == "metadata" {
			body = []byte(`{"image":"ipfs://` + testImageCID + `"}`)
		}
		blocks.Store(req["cid"], body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cid":"` + req["cid"] + `","state":"started","pin_state":"pending","pin_pending":true,"fetch_ms":1,"total_ms":2}`))
	})
	engineMux.HandleFunc("/v1/pin", func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cid":"` + req["cid"].(string) + `","state":"ok","pin_pending":false}`))
	})
	engineMux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("engine_metric 1\n"))
	})
	socket := unixHTTPServer(t, engineMux)
	kubo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v0/block/stat"):
			body, ok := blocks.Load(r.URL.Query().Get("arg"))
			if !ok {
				http.Error(w, "missing", 500)
				return
			}
			_, _ = w.Write([]byte(`{"Size":` + strconv.Itoa(len(body.([]byte))) + `}`))
		case strings.HasPrefix(r.URL.Path, "/api/v0/pin/add"):
			_, _ = w.Write([]byte(`{"Pins":[]}`))
		case strings.HasPrefix(r.URL.Path, "/api/v0/pin/ls"):
			_, _ = w.Write([]byte(`{"Keys":{}}`))
		case strings.HasPrefix(r.URL.Path, "/ipfs/"):
			cidText := strings.TrimPrefix(r.URL.Path, "/ipfs/")
			body, ok := blocks.Load(cidText)
			if !ok {
				http.NotFound(w, r)
				return
			}
			if cidText == testImageCID {
				w.Header().Set("Content-Type", "image/png")
			} else {
				w.Header().Set("Content-Type", "application/json")
			}
			_, _ = w.Write(body.([]byte))
		default:
			http.NotFound(w, r)
		}
	}))
	return socket, kubo
}

func runtimePumpServer(t *testing.T, mint string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			"txType": "create", "mint": mint, "uri": "ipfs://" + testMetaCID, "image": "ipfs://" + testImageCID,
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
}

func TestRuntimeEndToEndSolanaEvent(t *testing.T) {
	mint := "11111111111111111111111111111111"
	engineSocket, kubo := runtimeFakeBackend(t)
	defer kubo.Close()
	pump := runtimePumpServer(t, mint)
	defer pump.Close()
	config := DefaultRuntimeConfig()
	config.AcceleratorSocket = engineSocket
	config.IPFSAPI = kubo.URL
	config.IPFSGateway = kubo.URL
	config.PublicGateway = kubo.URL
	config.StatePath = t.TempDir() + "/state.sqlite"
	config.Port = 0
	config.Workers = 1
	config.QueueSize = 8
	config.EarlyWSRoots = false
	config.EnableBSC = false
	config.EnableSolana = true
	config.PumpPortalWS = []string{wsTestURL(pump)}
	config.SolanaWSS = nil
	runtime, err := StartRuntime(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	deadline := time.Now().Add(3 * time.Second)
	var row TokenRow
	var found bool
	for time.Now().Before(deadline) {
		row, found, err = runtime.Store.TokenGet("solana", mint)
		if err == nil && found && row.Status == "ok" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !found || row.Status != "ok" || row.CID != testImageCID {
		snapshot, _ := runtime.Store.Snapshot()
		t.Fatalf("row=%+v found=%v err=%v counters=%v", row, found, err, snapshot.Counters)
	}
	response, err := http.Get(runtime.APIURL + "/tokens/solana/" + mint)
	if err != nil {
		t.Fatal(err)
	}
	var apiRow map[string]any
	if err := json.NewDecoder(response.Body).Decode(&apiRow); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if apiRow["status"] != "ok" || apiRow["cid"] != testImageCID {
		t.Fatalf("apiRow=%v", apiRow)
	}
	response, err = http.Get(runtime.APIURL + "/metrics/prometheus")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := ioReadAll(response)
	_ = response.Body.Close()
	if !strings.Contains(string(body), "engine_metric 1") || !strings.Contains(string(body), "ipfs_fetchd_candidates_seen_total") {
		t.Fatalf("metrics=%s", body)
	}
}

func ioReadAll(response *http.Response) ([]byte, error) {
	defer response.Body.Close()
	return io.ReadAll(response.Body)
}

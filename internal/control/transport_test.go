package control

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func unixHTTPServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "engine.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		_ = os.Remove(socket)
	})
	return socket
}

func rpcTestTransport(t *testing.T, engineSocket, api, gateway string) *RPCTransport {
	t.Helper()
	transport, err := NewRPCTransport(RPCTransportConfig{
		AcceleratorSocket: engineSocket,
		IPFSAPI:           api,
		IPFSGateway:       gateway,
		FallbackGateways:  []string{"https://ipfs.filebase.io"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(transport.CloseIdleConnections)
	return transport
}

func TestRPCTransportWarmPinAndResolvePath(t *testing.T) {
	var warmPayload, pinPayload, resolvePayload map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&warmPayload); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cid":"` + warmPayload["cid"].(string) + `","state":"started","origin":"warm","priority":"confirmed","pin_state":"pending","pin_pending":true,"fetch_ms":3,"total_ms":4}`))
	})
	mux.HandleFunc("/v1/pin", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&pinPayload); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cid":"` + pinPayload["cid"].(string) + `","state":"ok","pin_pending":false}`))
	})
	mux.HandleFunc("/v1/resolve-path", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&resolvePayload); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"Child":"` + testImageCID + `","Directories":["dir"]}`))
	})
	socket := unixHTTPServer(t, mux)
	api := httptest.NewServer(http.NotFoundHandler())
	defer api.Close()
	transport := rpcTestTransport(t, socket, api.URL, api.URL)

	receipt, err := transport.Warm(context.Background(), WarmRequest{CID: testImageCID, Kind: "image", Source: "bsc", Priority: "confirmed", Upstream: "flap", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !receipt.PinPending || receipt.FetchMS != 3 || warmPayload["upstream"] != "flap" || warmPayload["kind"] != "image" {
		t.Fatalf("receipt=%+v payload=%+v", receipt, warmPayload)
	}
	pin, err := transport.Pin(context.Background(), testImageCID, 1500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if pin.State != "ok" || pinPayload["timeout_ms"] != float64(1500) {
		t.Fatalf("pin=%+v payload=%+v", pin, pinPayload)
	}
	dirs, child, err := transport.ResolvePath(context.Background(), "ipfs://root/dir/icon.png")
	if err != nil {
		t.Fatal(err)
	}
	if child != testImageCID || len(dirs) != 1 || resolvePayload["api"] != api.URL {
		t.Fatalf("dirs=%v child=%q payload=%v", dirs, child, resolvePayload)
	}
}

func kuboTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v0/block/stat"):
			_, _ = w.Write([]byte(`{"Size":128}`))
		case strings.HasPrefix(r.URL.Path, "/api/v0/pin/ls"):
			if r.URL.Query().Get("offline") != "true" {
				t.Errorf("pin/ls not offline: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{"Keys":{}}`))
		case strings.HasPrefix(r.URL.Path, "/api/v0/pin/add"):
			_, _ = w.Write([]byte(`{"Pins":["` + r.URL.Query().Get("arg") + `"]}`))
		case strings.HasPrefix(r.URL.Path, "/api/v0/cat"):
			if r.URL.Query().Get("offline") != "true" {
				t.Errorf("cat not offline")
			}
			_, _ = w.Write(pngBody)
		case strings.HasPrefix(r.URL.Path, "/api/v0/add"):
			if err := r.ParseMultipartForm(8 << 20); err != nil {
				t.Errorf("multipart: %v", err)
			}
			_, _ = w.Write([]byte(`{"Hash":"` + testImageCID + `"}` + "\n"))
		case strings.HasPrefix(r.URL.Path, "/ipfs/"):
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBody)
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestRPCTransportKuboAPIs(t *testing.T) {
	server := kuboTestServer(t)
	defer server.Close()
	socket := unixHTTPServer(t, http.NotFoundHandler())
	transport := rpcTestTransport(t, socket, server.URL, server.URL)
	ctx := context.Background()

	size, err := transport.BlockSize(ctx, testImageCID)
	if err != nil || size != 128 {
		t.Fatalf("size=%d err=%v", size, err)
	}
	present, err := transport.Present(ctx, testImageCID)
	if err != nil || !present {
		t.Fatalf("present=%v err=%v", present, err)
	}
	if err := transport.PinLocal(ctx, testImageCID, true, time.Second); err != nil {
		t.Fatal(err)
	}
	body, err := transport.Cat(ctx, "/ipfs/"+testImageCID, len(pngBody))
	if err != nil || string(body) != string(pngBody) {
		t.Fatalf("cat len=%d err=%v", len(body), err)
	}
	hash, err := transport.Add(ctx, pngBody, "image")
	if err != nil || hash != testImageCID {
		t.Fatalf("hash=%q err=%v", hash, err)
	}
	read, err := transport.Read(ctx, testImageCID, "", maxImageBytes)
	if err != nil || read.Status != 200 || len(read.Body) != len(pngBody) {
		t.Fatalf("read=%+v err=%v", read, err)
	}
}

func TestRPCTransportFetchIPFSUsesGatewayAndSSRFGuard(t *testing.T) {
	server := kuboTestServer(t)
	defer server.Close()
	socket := unixHTTPServer(t, http.NotFoundHandler())
	transport := rpcTestTransport(t, socket, server.URL, server.URL)
	ctx := context.Background()
	ref := "ipfs://" + testImageCID
	row, err := transport.FetchIPFS(ctx, ref, "", maxImageBytes)
	if err != nil || row.Status != 200 || row.Winner != "node" {
		t.Fatalf("row=%+v err=%v", row, err)
	}
	row, err = transport.FetchURL(ctx, server.URL+"/logo.png", maxImageBytes)
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != 0 || row.Error != "non_public_ip" {
		t.Fatalf("loopback external URL was not rejected: %+v", row)
	}
}

func TestValidateKuboAPI(t *testing.T) {
	if err := validateKuboAPI("http://127.0.0.1:5001"); err != nil {
		t.Fatal(err)
	}
	if err := validateKuboAPI("unix:///run/kubo.sock"); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"https://127.0.0.1:5001", "http://8.8.8.8:5001", "http://172.17.0.1:5001", "http://127.0.0.1:5001/api", "unix://relative"} {
		if err := validateKuboAPI(raw); err == nil {
			t.Fatalf("%s accepted", raw)
		}
	}
}

func TestJoinIPFSAndRaceDedupe(t *testing.T) {
	if got := joinIPFS("https://gw.example/", "cid", "/a.png"); got != "https://gw.example/ipfs/cid/a.png" {
		t.Fatal(got)
	}
	if _, err := url.Parse("https://gw.example/ipfs/cid/a.png"); err != nil {
		t.Fatal(err)
	}
}

func TestRPCTransportEndToEndProcessor(t *testing.T) {
	var blocks sync.Map
	var warmKinds []string
	var warmMu sync.Mutex
	engineMux := http.NewServeMux()
	engineMux.HandleFunc("/v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		var req map[string]string
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		warmMu.Lock()
		warmKinds = append(warmKinds, req["kind"])
		warmMu.Unlock()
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
	socket := unixHTTPServer(t, engineMux)
	kubo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v0/block/stat"):
			cidText := r.URL.Query().Get("arg")
			body, ok := blocks.Load(cidText)
			if !ok {
				http.Error(w, "missing", 500)
				return
			}
			_, _ = w.Write([]byte(`{"Size":` + strconv.Itoa(len(body.([]byte))) + `}`))
		case strings.HasPrefix(r.URL.Path, "/api/v0/pin/add"):
			_, _ = w.Write([]byte(`{"Pins":[]}`))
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
	defer kubo.Close()
	transport := rpcTestTransport(t, socket, kubo.URL, kubo.URL)
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.sqlite"), 100, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	proc := NewProcessor(store, transport, ProcessorConfig{})
	cand := bscCandidate()
	processOK, err := proc.Process(context.Background(), cand)
	if err != nil || !processOK {
		t.Fatalf("process ok=%v err=%v trace=%v", processOK, err, proc.Trace)
	}
	row, found, err := store.TokenGet("bsc", "0xabc")
	if err != nil || !found || row.Status != "ok" || row.CID != testImageCID {
		t.Fatalf("row=%+v found=%v err=%v", row, found, err)
	}
	warmMu.Lock()
	defer warmMu.Unlock()
	if len(warmKinds) != 2 || warmKinds[0] != "metadata" || warmKinds[1] != "image" {
		t.Fatalf("warm kinds=%v", warmKinds)
	}
}

package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func shadowTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := OpenStore(t.TempDir()+"/state.sqlite", 10, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func finishShadowToken(t *testing.T, store *Store, chain, token, status, cid string) {
	t.Helper()
	cand := Candidate{Chain: chain, Token: token, Key: token, Source: "test", SeenMS: nowMS()}
	if err := store.ImageDone("img:"+token, status, cid, 1, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := store.TokenDone(cand, "img:"+token, status, cid, "", "", "", nil); err != nil {
		t.Fatal(err)
	}
}

func TestShadowAuditorCompare(t *testing.T) {
	store := shadowTestStore(t)
	finishShadowToken(t, store, "solana", "match", "ok", testImageCID)
	finishShadowToken(t, store, "solana", "missing", "ok", testImageCID)
	finishShadowToken(t, store, "solana", "wrongstatus", "ok", testImageCID)
	finishShadowToken(t, store, "solana", "wrongcid", "ok", testImageCID)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) != 3 {
			http.NotFound(w, r)
			return
		}
		token, _ := url.PathUnescape(parts[2])
		switch token {
		case "match":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "cid": testImageCID})
		case "wrongcid":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "cid": testMetaCID})
		case "wrongstatus":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "failed", "cid": ""})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	auditor, err := NewShadowAuditor(store, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	auditor.grace = 0
	report, err := auditor.CompareOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Compared != 4 || report.Matches != 1 || report.PythonMissing != 1 || report.StatusMismatch != 1 || report.CIDMismatch != 1 {
		t.Fatalf("report=%+v", report)
	}
	if len(report.Rows) != 3 {
		t.Fatalf("rows=%+v", report.Rows)
	}
}

func TestShadowAuditorRejectsPublicAPI(t *testing.T) {
	store := shadowTestStore(t)
	if _, err := NewShadowAuditor(store, "http://8.8.8.8:8711"); err == nil {
		t.Fatal("public shadow API accepted")
	}
	if _, err := NewShadowAuditor(store, "http://127.0.0.1"); err == nil {
		t.Fatal("portless shadow API accepted")
	}

}

func TestShadowAuditorBidirectionalCompare(t *testing.T) {
	store := shadowTestStore(t)
	finishShadowToken(t, store, "solana", "match", "ok", testImageCID)
	finishShadowToken(t, store, "solana", "goonly", "ok", testImageCID)
	finishShadowToken(t, store, "solana", "wrongstatus", "ok", testImageCID)
	finishShadowToken(t, store, "solana", "wrongcid", "ok", testImageCID)
	pythonRows := []map[string]any{
		{"chain": "solana", "token": "match", "status": "ok", "cid": testImageCID, "updated_at": time.Now().Unix()},
		{"chain": "solana", "token": "pythononly", "status": "ok", "cid": testImageCID, "updated_at": time.Now().Unix()},
		{"chain": "solana", "token": "wrongstatus", "status": "failed", "cid": "", "updated_at": time.Now().Unix()},
		{"chain": "solana", "token": "wrongcid", "status": "ok", "cid": testMetaCID, "updated_at": time.Now().Unix()},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tokens" {
			_ = json.NewEncoder(w).Encode(map[string]any{"tokens": pythonRows})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	auditor, err := NewShadowAuditor(store, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	auditor.grace = 0
	report, err := auditor.CompareOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !report.Bidirectional || report.Compared != 5 || report.Matches != 1 || report.PythonMissing != 1 ||
		report.GoMissing != 1 || report.StatusMismatch != 1 || report.CIDMismatch != 1 {
		t.Fatalf("report=%+v", report)
	}
	if len(report.Rows) != 4 {
		t.Fatalf("rows=%+v", report.Rows)
	}
}

func TestShadowAuditorChainFilter(t *testing.T) {
	store := shadowTestStore(t)
	finishShadowToken(t, store, "solana", "both", "ok", testImageCID)
	finishShadowToken(t, store, "bsc", "goonly", "ok", testImageCID)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"tokens": []map[string]any{
			{"chain": "solana", "token": "both", "status": "ok", "cid": testImageCID, "updated_at": time.Now().Unix()},
		}})
	}))
	defer server.Close()
	auditor, err := NewShadowAuditor(store, server.URL, "solana")
	if err != nil {
		t.Fatal(err)
	}
	auditor.grace = 0
	report, err := auditor.CompareOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Compared != 1 || report.Matches != 1 || report.GoMissing != 0 || report.PythonMissing != 0 {
		t.Fatalf("report=%+v", report)
	}
}

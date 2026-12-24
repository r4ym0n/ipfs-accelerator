package engine

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/go-cid"
)

func TestPinataRawCompetition(t *testing.T) {
	b := dag.NewRawNode([]byte("valid"))
	t.Setenv("ENABLE_PINATA", "1")
	t.Setenv("GATEWAY_PINATA_RAW", "1")
	t.Setenv("PINATA_RPM", "5")
	t.Setenv("PINATA_HOST", "not.mypinata.cloud.invalid")
	if pinataFallback("/private") != nil {
		t.Fatal("untrusted host")
	}
	t.Setenv("PINATA_HOST", "test.mypinata.cloud")
	for _, mode := range []string{"success", "invalid", "budget", "preview", "halt"} {
		t.Run(mode, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
			defer up.Close()
			g, _ := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
			f := pinataFallback("/private")
			g.pinata = f
			f.reserve = func(context.Context) bool { return mode != "budget" }
			var calls atomic.Int32
			f.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
				calls.Add(1)
				if req.URL.Host != "test.mypinata.cloud" || req.URL.RawQuery != "format=raw" {
					t.Error("unexpected destination")
				}
				data := b.RawData()
				code := 200
				if mode == "invalid" {
					data = []byte("wrong")
				}
				if mode == "halt" {
					code = 429
				}
				return &http.Response{StatusCode: code, Body: io.NopCloser(bytes.NewReader(data))}, nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if mode == "preview" {
				ctx = context.WithValue(ctx, previewRequest{}, true)
			}
			r := g.fetch(ctx, b.Cid())
			if mode == "success" {
				if r.winner != "pinata" || !bytes.Equal(r.data, b.RawData()) {
					t.Fatal(r.winner)
				}
			} else if r.status == 200 {
				t.Fatal("unverified success")
			}
			if (mode == "budget" || mode == "preview") && calls.Load() != 0 {
				t.Fatal("paid request")
			}
			if f.stopped.Load() != (mode == "halt") {
				t.Fatal("halt policy")
			}
		})
	}
}

func TestPrivatePinataReservation(t *testing.T) {
	t.Setenv("PINATA_HOST", "test.mypinata.cloud")
	t.Setenv("ENABLE_PINATA", "1")
	t.Setenv("GATEWAY_PINATA_RAW", "1")
	t.Setenv("PINATA_RPM", "1")
	path := filepath.Join(t.TempDir(), "worker.sock")
	f := pinataFallback(path)
	if f.reserve(context.Background()) {
		t.Fatal("unreachable worker allowed traffic")
	}
	l, e := net.Listen("unix", path)
	if e != nil {
		t.Fatal(e)
	}
	var calls atomic.Int32
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/reserve" || r.URL.RawQuery != "" {
			t.Error("unsafe reservation")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(204)
		} else {
			w.WriteHeader(429)
		}
	})}
	go srv.Serve(l)
	defer srv.Close()
	if !f.reserve(context.Background()) || f.reserve(context.Background()) {
		t.Fatal("reservation not enforced")
	}
}

package engine

import (
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/go-cid"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetryRecovery(t *testing.T) {
	b := dag.NewRawNode([]byte("recovered"))
	var calls atomic.Int32
	u := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			w.WriteHeader(404)
			return
		}
		w.Write(b.RawData())
	}))
	defer u.Close()
	g, _ := newGateway(u.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	read := func() int {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
		return w.Code
	}
	for _, want := range []int{404, 404, 503} {
		if got := read(); got != want {
			t.Fatalf("got %d want %d", got, want)
		}
	}
	if calls.Load() != 2 {
		t.Fatal("repeated upstream")
	}
	time.Sleep(300 * time.Millisecond)
	if read() != 200 || calls.Load() != 3 {
		t.Fatal("recovery failed")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.failures) > 0 {
		t.Fatal("failure state retained")
	}
}
func TestBackoffBound(t *testing.T) {
	g := gatewayReader{failures: make(map[cid.Cid]recentFailure)}
	c := dag.NewRawNode([]byte("x")).Cid()
	now := time.Now()
	for _, ms := range []int{0, 250, 500, 1000, 2000, 4000, 8000, 8000} {
		g.remember(c, 504, now)
		f := g.failures[c]
		if ms == 0 && !f.retry.IsZero() || ms != 0 && f.retry.Sub(now) != time.Duration(ms)*time.Millisecond {
			t.Fatal(f)
		}
		now = now.Add(3 * time.Second)
	}
	g.remember(c, 404, now.Add(time.Minute))
	if g.failures[c].count != 1 {
		t.Fatal("not expired")
	}
	for i := range maxRecentFailures + 10 {
		g.remember(dag.NewRawNode([]byte{byte(i), byte(i >> 8)}).Cid(), 502, now)
	}
	if len(g.failures) != maxRecentFailures {
		t.Fatal(len(g.failures))
	}
}

func TestRetryLaterHeaderReflectsBackoff(t *testing.T) {
	c := dag.NewRawNode([]byte("negative-backoff")).Cid()
	g, _ := newGateway("http://127.0.0.1:8080", func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	g.failures[c] = recentFailure{count: 6, last: time.Now(), retry: time.Now().Add(3 * time.Second)}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+c.String(), nil))
	if w.Code != 503 || w.Header().Get("Retry-After") != "3" {
		t.Fatalf("%d retry-after=%q", w.Code, w.Header().Get("Retry-After"))
	}
}

package engine

import (
	"fmt"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/go-cid"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Hold every admitted upstream until all callers have joined or been rejected.
func TestGatewayBurst(t *testing.T) {
	for _, mode := range []string{"duplicate", "short", "stalled"} {
		distinct := mode != "duplicate"
		t.Run(mode, func(t *testing.T) {
			var hits, ok, busy atomic.Int32
			gate := make(chan struct{})
			files := map[string]string{}
			paths := make([]string, 100)
			for i := range paths {
				id := 0
				if distinct {
					id = i
				}
				body := fmt.Sprint("image-", id)
				paths[i] = "/ipfs/" + dag.NewRawNode([]byte(body)).Cid().String()
				files[paths[i]] = body
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				<-gate
				io.WriteString(w, files[r.URL.Path])
			}))
			defer server.Close()
			g, err := newGateway(server.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
			if err != nil {
				t.Fatal(err)
			}
			g.log = slog.New(slog.NewTextHandler(io.Discard, nil))
			var wg sync.WaitGroup
			for _, path := range paths {
				wg.Add(1)
				go func() {
					defer wg.Done()
					w := httptest.NewRecorder()
					g.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
					if w.Code == 503 {
						busy.Add(1)
						return
					}
					if w.Code != 200 || w.Body.String() != files[path] {
						t.Errorf("bad response %d", w.Code)
						return
					}
					ok.Add(1)
				}()
			}
			deadline := time.Now().Add(2 * time.Second)
			for {
				g.mu.Lock()
				readers := 0
				for _, j := range g.active {
					if mode != "stalled" || j.reserved {
						readers += j.readers
					}
				}
				g.mu.Unlock()
				if readers+int(busy.Load()) == len(paths) {
					break
				}
				if time.Now().After(deadline) {
					t.Error("admission timeout")
					break
				}
				time.Sleep(time.Millisecond)
			}
			close(gate)
			wg.Wait()
			g.mu.Lock()
			if g.jobs != 0 || g.coldJobs != 0 || g.fastJobs != 0 || g.followers != 0 || len(g.active) != 0 || len(g.slots) != 0 || len(g.fastSlots) != 0 {
				t.Error("reservation leak")
			}
			g.mu.Unlock()
			t.Logf("readers=%d busy=%d upstream=%d", ok.Load(), busy.Load(), hits.Load())
			if mode == "short" && (hits.Load() != 100 || ok.Load() != 100 || busy.Load() != 0) {
				t.Error("queue did not drain")
			}
			if mode == "stalled" && (hits.Load() != 24 || ok.Load() != 24 || busy.Load() != 76) {
				t.Error("lost upstream bound")
			}
			if !distinct && (hits.Load() != 1 || ok.Load() != 100 || busy.Load() != 0) {
				t.Error("duplicates consume upstream slots")
			}
		})
	}
}

func TestFollowerBudget(t *testing.T) {
	c := dag.NewRawNode([]byte("busy")).Cid()
	existing := &sharedRead{readers: 1, cancel: func() {}}
	g := gatewayReader{active: map[cid.Cid]*sharedRead{c: existing}, jobs: 1, coldJobs: 1}
	for range maxReadFollowers {
		if j, joined, _ := g.admit(c); !joined || j != existing {
			t.Fatal("too few slots")
		}
	}
	if j, _, _ := g.admit(c); j != nil {
		t.Fatal("unbounded followers")
	}
	for range maxReadFollowers + 1 {
		g.leave(c, existing)
	}
	if g.jobs != 0 || g.coldJobs != 0 || g.fastJobs != 0 || g.followers != 0 {
		t.Fatal("reservation leak")
	}
}

package engine

import (
	"context"
	"errors"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/go-cid"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGatewayDirectDiagnostics(t *testing.T) {
	b := dag.NewRawNode([]byte("local"))
	for _, tc := range []struct {
		name, expected string
		err            error
	}{
		{"fast", "not_started", nil}, {"busy", "busy", nil}, {"joined", "pending", nil},
		{"miss", "no_verified_block", errNoBlock}, {"timeout", "timeout", context.DeadlineExceeded}, {"bad", "fetch_error", errors.New("depth")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-start:
				case <-r.Context().Done():
					return
				}
				w.Write(b.RawData())
			}))
			defer srv.Close()
			f := &flight{ready: make(chan struct{}), started: time.Now(), err: tc.err}
			if tc.err != nil {
				close(f.ready)
			}
			g, e := newGateway(srv.URL, func(c cid.Cid, join bool) (*flight, string) {
				if tc.name == "fast" {
					return nil, "local_root"
				}
				if tc.name == "busy" {
					if join {
						return nil, "local_root"
					}
					close(start)
					return nil, "busy"
				}
				return f, "join_warm"
			})
			if e != nil {
				t.Fatal(e)
			}
			if tc.name == "fast" {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				// Kubo can return before the timer or after a second, still empty lookup.
				close(start)
				r := g.fetch(ctx, b.Cid())
				if r.direct != tc.expected {
					t.Fatal(r.direct)
				}
				return
			}
			if tc.name != "busy" {
				time.AfterFunc(25*time.Millisecond, func() { close(start) })
			}
			w := httptest.NewRecorder()
			g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
			if w.Header().Get("X-Accelerator-Winner") != "kubo" || w.Header().Get("X-Accelerator-Bitswap") != tc.expected {
				t.Fatal(w.Header())
			}
		})
	}
}

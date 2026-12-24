package engine

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/go-cid"
)

func testReader(t *testing.T, fn http.HandlerFunc) *gatewayReader {
	t.Helper()
	srv := httptest.NewServer(fn)
	t.Cleanup(srv.Close)
	g, e := newGateway(srv.URL, func(cid.Cid, bool) (*flight, string) { return nil, "miss" })
	if e != nil {
		t.Fatal(e)
	}
	return g
}
func TestGatewayThreshold(t *testing.T) {
	for _, s := range []string{"", "0", "17", "-1", "4.5", "1e1", "04"} {
		t.Setenv("GATEWAY_MAX_FILE_MB", s)
		if _, e := gatewayLimit(); e == nil {
			t.Fatal(s)
		}
	}
	t.Setenv("GATEWAY_MAX_FILE_MB", "16")
	g := testReader(t, func(http.ResponseWriter, *http.Request) {})
	if g.limit != 16<<20 || cap(g.slots) != 6 {
		t.Fatal(g.limit, cap(g.slots))
	}
}

func TestImagePrefetchLimit(t *testing.T) {
	t.Setenv("IMAGE_PREFETCH_MB", "8")
	if limit, err := fileLimit("IMAGE_PREFETCH_MB", 0); err != nil || limit != 8<<20 {
		t.Fatal(limit, err)
	}
	t.Setenv("IMAGE_PREFETCH_MB", "17")
	if _, err := fileLimit("IMAGE_PREFETCH_MB", 0); err == nil {
		t.Fatal("bad limit")
	}
}

func TestStreamBoundary(t *testing.T) {
	t.Setenv("GATEWAY_MAX_FILE_MB", "1")
	for _, chunked := range []bool{false, true} {
		for _, n := range []int{1 << 20, 1<<20 + 1} {
			data := bytes.Repeat([]byte("z"), n)
			path := "/ipfs/" + dag.NewRawNode(data).Cid().String()
			var hits atomic.Int32
			g := testReader(t, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Set-Cookie", "ignored")
				if chunked {
					w.(http.Flusher).Flush()
				} else {
					w.Header().Set("Content-Length", strconv.Itoa(n))
				}
				w.Write(data)
			})
			w := httptest.NewRecorder()
			g.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), data) || hits.Load() != 1 || w.Header().Get("Set-Cookie") != "" || (w.Header().Get("X-Accelerator-Winner") == "kubo_stream") != (n > 1<<20) {
				t.Fatal(n, chunked, w.Code, w.Body.Len(), hits.Load())
			}
		}
	}
}
func TestStreamCancel(t *testing.T) {
	t.Setenv("GATEWAY_MAX_FILE_MB", "1")
	path := "/ipfs/" + dag.NewRawNode([]byte("stream")).Cid().String()
	done := make(chan struct{})
	g := testReader(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "2000000")
		w.Write(make([]byte, 65536))
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(done)
		case <-time.After(3 * time.Second):
		}
	})
	srv := httptest.NewServer(g)
	defer srv.Close()
	res, e := srv.Client().Get(srv.URL + path)
	if e != nil {
		t.Fatal(e)
	}
	res.Body.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("upstream still active")
	}
}
func TestStreamConditional(t *testing.T) {
	t.Setenv("GATEWAY_MAX_FILE_MB", "1")
	path := "/ipfs/" + dag.NewRawNode([]byte("conditional")).Cid().String()
	g := testReader(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") != "" {
			t.Error("unexpected cookie")
		}
		w.Header().Set("ETag", `"x"`)
		if r.Header.Get("If-None-Match") == `"x"` {
			w.WriteHeader(304)
			return
		}
		w.Header().Set("Content-Length", "2000000")
		w.WriteHeader(200)
	})
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Set("If-None-Match", `"x"`)
	req.Header.Set("Cookie", "ignored")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, req)
	if w.Code != 304 || w.Body.Len() != 0 || w.Header().Get("ETag") != `"x"` {
		t.Fatal(w.Code, w.Header())
	}
}

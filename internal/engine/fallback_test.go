package engine

import (
	"bytes"
	"context"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	"github.com/ipfs/go-cid"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (fn transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }
func TestSingleFile(t *testing.T) {
	raw := dag.NewRawNode([]byte("verified"))
	if b, _ := singleFile(raw.Cid(), []byte("wrong")); b != nil {
		t.Fatal("hash mismatch accepted")
	}
	root := dag.NodeWithData(unixfs.FilePBData(raw.RawData(), uint64(len(raw.RawData()))))
	if b, _ := singleFile(root.Cid(), root.RawData()); !bytes.Equal(b, raw.RawData()) {
		t.Fatal("inline UnixFS rejected")
	}
	if err := root.AddNodeLink("", raw); err != nil {
		t.Fatal(err)
	}
	if b, _ := singleFile(root.Cid(), root.RawData()); b != nil {
		t.Fatal("accepted incomplete DAG")
	}
	dir := dag.NodeWithData(unixfs.FolderPBData())
	if b, _ := singleFile(dir.Cid(), dir.RawData()); b != nil {
		t.Fatal("accepted directory")
	}
}

func TestSharedReadCancellation(t *testing.T) {
	b := dag.NewRawNode([]byte("complete"))
	path := "/ipfs/" + b.Cid().String()
	var upstream, external atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstream.Add(1)
		<-r.Context().Done()
	}))
	defer up.Close()
	g, _ := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	g.fallback = newFallback()
	g.fallback.delay = 25 * time.Millisecond
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	g.fallback.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "ipfs.filebase.io" || req.URL.Path != path || req.URL.RawQuery != "format=raw" || req.Header.Get("Authorization") != "" {
			t.Error("unexpected request")
		}
		external.Add(1)
		ready <- struct{}{}
		select {
		case <-release:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(b.RawData()))}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan struct{})
	go func() {
		defer close(first)
		g.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil).WithContext(ctx))
	}()
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("no hedge")
	}
	result := make(chan *httptest.ResponseRecorder, 8)
	for range 8 {
		go func() {
			w := httptest.NewRecorder()
			g.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			result <- w
		}()
	}
	deadline := time.Now().Add(time.Second)
	for {
		g.mu.Lock()
		j := g.active[b.Cid()]
		ok := j != nil && j.readers == 9
		g.mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("waiters missing")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-first
	close(release)
	for range 8 {
		w := <-result
		if w.Code != 200 || w.Body.String() != "complete" || w.Header().Get("X-Accelerator-Winner") != "filebase" {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	if upstream.Load() != 1 || external.Load() != 1 {
		t.Fatal(upstream.Load(), external.Load())
	}
}

func TestFallbackLimits(t *testing.T) {
	c := dag.NewRawNode([]byte("good")).Cid()
	for _, code := range []int{200, 301, 401, 403, 429} {
		f := newFallback()
		var count int
		f.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
			count++
			return &http.Response{StatusCode: code, Header: http.Header{"Location": []string{"https://example.invalid/"}}, Body: io.NopCloser(bytes.NewBufferString("bad"))}, nil
		})
		for range 2 {
			if b, _ := f.get(context.Background(), c); b != nil {
				t.Fatal("invalid response")
			}
		}
		if code >= 400 && count != 1 || code < 400 && count != 2 {
			t.Fatalf("%d requests for %d", count, code)
		}
	}
	f := newFallback()
	f.slots <- struct{}{}
	f.slots <- struct{}{}
	if _, s := f.get(context.Background(), c); s != "busy" {
		t.Fatal(s)
	}
}

func TestSkipRedundantRoot(t *testing.T) {
	b := dag.NewRawNode([]byte("root"))
	up := httptest.NewServer(http.NotFoundHandler())
	defer up.Close()
	f := &flight{started: time.Now(), done: make(chan struct{}), err: io.ErrUnexpectedEOF}
	f.bytes.Store(4)
	close(f.done)
	g, _ := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_warm" })
	g.fallback = newFallback()
	g.fallback.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		t.Error("repeated known root")
		return nil, io.ErrUnexpectedEOF
	})
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
	if w.Code != 404 {
		t.Fatal(w.Code)
	}
}

func TestFallbackDelayFromEnv(t *testing.T) {
	for _, x := range []struct {
		value string
		want  time.Duration
		bad   bool
	}{
		{"", 1500 * time.Millisecond, false},
		{"500", 500 * time.Millisecond, false},
		{"0", 0, false},
		{"4001", 0, true},
	} {
		t.Run("value_"+x.value, func(t *testing.T) {
			if x.value != "" {
				t.Setenv("GATEWAY_FILEBASE_FALLBACK_MS", x.value)
			}
			got, err := fallbackDelayFromEnv()
			if (err != nil) != x.bad || (!x.bad && got != x.want) {
				t.Fatal(got, err)
			}
		})
	}
}

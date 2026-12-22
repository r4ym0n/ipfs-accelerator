package engine

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestPublicModes(t *testing.T) {
	const id = "QmdY2JwMcMLKGHF7ZwEXcMBqsaCzK3dJZSgrGnHYK12aeg"
	socket := filepath.Join(t.TempDir(), "u.sock")
	origin := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ipfs/"+id {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, "original")
	})
	standard := UnifiedGateway(origin, socket, false)
	aggressive := UnifiedGateway(origin, socket, true)
	check := func(h http.Handler, path, expected string) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || w.Body.String() != expected {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
	}
	check(aggressive, "/ipfs/"+id, "original")
	check(standard, "/ipfs_v2/"+id, "original")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/auto/"+id {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("X-Content-Kind", "logo")
		io.WriteString(w, "thumbnail")
	})}
	defer srv.Close()
	go srv.Serve(l)
	check(standard, "/ipfs/"+id, "original")
	check(standard, "/ipfs_v2/"+id, "thumbnail")
	check(aggressive, "/ipfs/"+id, "thumbnail")
	for _, path := range []string{"/ipfs_v2/" + id + "/x", "/ipfs_v2/" + id + "?x", "/ipfs_v2/bad", "/logo/" + id, "/v1/warm"} {
		w := httptest.NewRecorder()
		aggressive.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code < 400 {
			t.Fatal(path, w.Code)
		}
	}
}

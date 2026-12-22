package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

func gatewayLimit() (int, error) {
	return fileLimit("GATEWAY_MAX_FILE_MB", maxBytes)
}
func fileLimit(name string, fallback int) (int, error) {
	s, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || n > 16 || strconv.Itoa(n) != s {
		return 0, errors.New(name + " must be 1..16 MiB")
	}
	return n << 20, nil
}

// A shared read can hand the live Kubo body to exactly one full GET.
// Other readers get independent streams, with their own request context.
type handoff struct {
	mu     sync.Mutex
	res    *http.Response
	prefix []byte
	cancel context.CancelFunc
}

func (s *handoff) take() (*http.Response, []byte, context.CancelFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, p, cancel := s.res, s.prefix, s.cancel
	s.res, s.prefix, s.cancel = nil, nil, nil
	return res, p, cancel
}
func (s *handoff) discard() {
	if s == nil {
		return
	}
	if res, _, cancel := s.take(); res != nil {
		cancel()
		res.Body.Close()
	}
}

func (g *gatewayReader) streamKubo(w *responseStats, r *http.Request, path string, s *handoff) {
	headers := make(http.Header)
	for _, k := range []string{"Range", "If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if v := r.Header.Get(k); v != "" {
			headers.Set(k, v)
		}
	}
	var res *http.Response
	var prefix []byte
	var cancel context.CancelFunc
	if len(headers) == 0 && r.Method == "GET" {
		res, prefix, cancel = s.take()
	} else {
		s.discard()
	}
	if res == nil {
		ctx, stop := context.WithCancel(r.Context())
		cancel = stop
		req, err := http.NewRequestWithContext(ctx, r.Method, g.base+path, nil)
		if err == nil {
			req.Header = headers
			timeout := time.AfterFunc(30*time.Second, stop)
			res, err = g.client.Do(req)
			timeout.Stop()
		}
		if err != nil {
			cancel()
			http.Error(w, "Kubo unavailable", 502)
			return
		}
	}
	defer res.Body.Close()
	defer cancel()
	stop := context.AfterFunc(r.Context(), cancel)
	defer stop()
	for _, k := range []string{"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified", "Cache-Control", "Content-Disposition", "Content-Encoding", "Expires", "Vary", "Retry-After"} {
		for _, v := range res.Header.Values(k) {
			w.Header().Add(k, v)
		}
	}
	if res.StatusCode == http.StatusOK && res.ContentLength >= 0 && res.Header.Get("Content-Encoding") == "" {
		w.Header().Set("X-UnixFS-Size", strconv.FormatInt(res.ContentLength, 10))
	}
	ctl := http.NewResponseController(w)
	ctl.SetWriteDeadline(time.Now().Add(30 * time.Second))
	w.WriteHeader(res.StatusCode)
	if r.Method == "HEAD" || res.StatusCode == 304 {
		return
	}
	src := io.MultiReader(bytes.NewReader(prefix), res.Body)
	buf := make([]byte, 64<<10)
	idle := time.AfterFunc(30*time.Second, cancel)
	defer idle.Stop()
	for {
		n, err := src.Read(buf)
		if n > 0 {
			idle.Reset(30 * time.Second)
			ctl.SetWriteDeadline(time.Now().Add(30 * time.Second))
			if _, e := w.Write(buf[:n]); e != nil {
				panic(http.ErrAbortHandler)
			}
		}
		if err != nil {
			if err != io.EOF || res.Trailer.Get("X-Stream-Error") != "" || (res.ContentLength >= 0 && int64(w.sent) != res.ContentLength) {
				w.failed = true
				panic(http.ErrAbortHandler)
			}
			return
		}
	}
}

package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/ipfs/go-cid"
)

// Only the private engine socket sees the original handler directly.
// This prevents recursive enhancement when /ipfs/ is in aggressive mode.
func UnifiedGateway(original http.Handler, socket string, aggressive bool) http.Handler {
	client := &http.Client{Timeout: 5200 * time.Millisecond,
		Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		}, DisableCompression: true, MaxConnsPerHost: 32, MaxIdleConnsPerHost: 16, IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	slots := make(chan struct{}, 64)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, v2 := strings.CutPrefix(r.URL.Path, "/ipfs_v2/")
		if !v2 {
			var ok bool
			key, ok = strings.CutPrefix(r.URL.Path, "/ipfs/")
			if !ok || !aggressive || strings.Contains(key, "/") {
				original.ServeHTTP(w, r)
				return
			}
		}
		if r.Method != "GET" && r.Method != "HEAD" {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "read only", 405)
			return
		}
		parts, valid := safeSegments(key)
		if !valid || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" || r.ContentLength != 0 {
			http.NotFound(w, r)
			return
		}
		if len(parts) > 1 {
			g, ok := original.(*gatewayReader)
			if !ok || g.paths == nil {
				http.NotFound(w, r)
				return
			}
		}
		c, err := cid.Decode(parts[0])
		if err != nil || !supported(c) {
			http.Error(w, "unsupported CID", 400)
			return
		}
		if len(parts) > 1 {
			g := original.(*gatewayReader)
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			child, status := g.paths.resolve(ctx, c, parts[1:])
			cancel()
			if status != 200 {
				http.Error(w, http.StatusText(status), status)
				return
			}
			if !supported(child) {
				http.Error(w, "unsupported child", 400)
				return
			}
			c = child
			w.Header().Set("X-Resolved-Cid", c.String())
		}
		key = c.String()
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "busy", 503)
			return
		}
		req, _ := http.NewRequestWithContext(r.Context(), "GET", "http://unix/auto/"+key, nil)
		res, err := client.Do(req)
		if err == nil {
			defer res.Body.Close()
			if res.StatusCode == 200 {
				kind := res.Header.Get("X-Content-Kind")
				body, e := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
				if e == nil && len(body) > 0 && len(body) <= 1<<20 && (kind == "metadata" || kind == "logo") {
					h := w.Header()
					h.Set("Content-Type", map[string]string{"metadata": "application/json", "logo": "image/webp"}[kind])
					h.Set("X-Content-Type-Options", "nosniff")
					h.Set("Content-Security-Policy", "default-src 'none'; sandbox")
					h.Set("X-Content-Kind", kind)
					h.Set("X-Accelerator-Winner", res.Header.Get("X-Source"))
					h.Set("X-Accelerator-Flight", res.Header.Get("X-Flight"))
					h.Set("ETag", fmt.Sprintf(`"v2-%x"`, sha256.Sum256(body)))
					if v2 {
						h.Set("Cache-Control", "public, max-age=3600")
					} else {
						h.Set("Cache-Control", "no-cache")
					}
					http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(body))
					return
				}
			}
		}
		if r.Context().Err() != nil {
			return
		}
		w.Header().Set("X-Content-Kind", "original")
		w.Header().Set("Cache-Control", "no-store")
		clone := r.Clone(r.Context())
		clone.URL.Path = "/ipfs/" + key
		original.ServeHTTP(w, clone)
	})
}

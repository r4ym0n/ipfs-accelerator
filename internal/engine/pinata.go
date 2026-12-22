package engine

import (
	"context"
	"net"
	"net/http"
	"os"
	"regexp"
	"time"
)

// Mark the internal request from the preview worker, which already races
// Pinata. A public header must never be able to select this behavior.
type previewRequest struct{}

func pinataFallback(socket string) *rawFallback {
	host := os.Getenv("PINATA_HOST")
	if socket == "" || os.Getenv("GATEWAY_PINATA_RAW") != "1" || os.Getenv("ENABLE_PINATA") != "1" || os.Getenv("PINATA_RPM") == "0" || !regexp.MustCompile(`^[a-z0-9-]{1,63}\.mypinata\.cloud$`).MatchString(host) {
		return nil
	}
	client := &http.Client{Timeout: 100 * time.Millisecond, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}, MaxConnsPerHost: 2, IdleConnTimeout: time.Minute}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	f := newFallback()
	f.host = host
	f.delay = 250 * time.Millisecond
	f.reserve = func(ctx context.Context) bool {
		req, _ := http.NewRequestWithContext(ctx, "POST", "http://unified/reserve", nil)
		r, e := client.Do(req)
		if e != nil {
			return false
		}
		defer r.Body.Close()
		return r.StatusCode == 204
	}
	return f
}

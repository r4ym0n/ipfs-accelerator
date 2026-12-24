package control

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"
)

var errInvalidLogoPort = errors.New("invalid logo port")

var logoCIDRE = regexp.MustCompile(`^(Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{58})$`)

// LogoFeed is the bounded, nonblocking delivery hook into the loopback enhanced-image sidecar.
type LogoFeed struct {
	client *http.Client
	base   string
	mu     sync.Mutex
	active map[string]bool
}

func NewLogoFeed(port int, unixSocket string) (*LogoFeed, error) {
	if unixSocket == "" && (port < 1 || port > 65535) {
		return nil, errInvalidLogoPort
	}
	transport := &http.Transport{MaxIdleConns: 4, IdleConnTimeout: 10 * time.Second}
	base := "http://127.0.0.1:" + strconv.Itoa(port)
	if unixSocket != "" {
		base = "http://unified"
		socket := unixSocket
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", socket)
		}
	}
	return &LogoFeed{client: &http.Client{Transport: transport, Timeout: 5500 * time.Millisecond}, base: base, active: map[string]bool{}}, nil
}

func (l *LogoFeed) Offer(cid string, meta bool) bool {
	if l == nil || !logoCIDRE.MatchString(cid) {
		return false
	}
	kind := "logo"
	if meta {
		kind = "metadata"
	}
	path := "/" + kind + "/" + cid
	l.mu.Lock()
	if l.active[path] || len(l.active) >= 4 {
		l.mu.Unlock()
		return false
	}
	l.active[path] = true
	l.mu.Unlock()
	go l.send(path, kind, cid)
	return true
}

func (l *LogoFeed) send(path, kind, cid string) {
	started := time.Now()
	status := 0
	response, err := l.client.Get(l.base + path)
	if err == nil {
		status = response.StatusCode
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, (1<<20)+1))
		_ = response.Body.Close()
	}
	l.mu.Lock()
	delete(l.active, path)
	l.mu.Unlock()
	if err != nil {
		log.Printf("logo_feed kind=%s cid=%s error=%v ms=%d", kind, cid, err, time.Since(started).Milliseconds())
		return
	}
	log.Printf("logo_feed kind=%s cid=%s status=%d ms=%d", kind, cid, status, time.Since(started).Milliseconds())
}

package engine

import (
	"context"
	"encoding/json"
	"errors"
	blocks "github.com/ipfs/go-block-format"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ipfs/go-cid"
)

func localKuboHost(host string) bool {
	ip := net.ParseIP(host)
	if ip.IsLoopback() {
		return true
	}
	if os.Getenv("IPFS_ALLOW_DOCKER0") != "1" || ip.To4() == nil || !ip.IsPrivate() || ip.String() != host {
		return false
	}
	dev, err := net.InterfaceByName("docker0")
	if err != nil {
		return false
	}
	addrs, err := dev.Addrs()
	if err != nil {
		return false
	}
	for _, a := range addrs {
		if subnet, ok := a.(*net.IPNet); ok && subnet.IP.To4() != nil {
			return subnet.IP.Equal(ip)
		}
	}
	return false
}

func Handler(n *Network, api string) (http.Handler, error) {
	private, _, err := Handlers(n, api, "")
	return private, err
}

// Handlers keeps the control socket and the read-only listener separate.
func Handlers(n *Network, api, gateway string) (http.Handler, http.Handler, error) {
	tr := &http.Transport{MaxConnsPerHost: 8, IdleConnTimeout: 30 * time.Second}
	base := strings.TrimSuffix(api, "/")
	if path, yes := strings.CutPrefix(base, "unix://"); yes && filepath.IsAbs(path) {
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", path)
		}
		base = "http://localhost"
	} else {
		u, e := url.Parse(base)
		if e != nil || u.Scheme != "http" || !localKuboHost(u.Hostname()) || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return nil, nil, errors.New("Kubo must be a private unix socket or HTTP loopback or approved docker0 IP:port")
		}
	}
	cl := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	earlyLimit, err := fileLimit("IMAGE_PREFETCH_MB", maxBytes)
	if err != nil {
		return nil, nil, err
	}
	var paths *pathReader
	if os.Getenv("ENABLE_UNIXFS_PATHS") == "1" {
		paths = newPaths(n, nil)
	}
	pool := &flights{active: make(map[cid.Cid]*flight)}
	var warmPaths *pathWarmer
	var fallback *rawFallback
	warmHTTP := os.Getenv("ENGINE_WARM_DAG_HTTP") == "1"
	if warmHTTP || (gateway != "" && os.Getenv("ENABLE_FILEBASE_FALLBACK") == "1") {
		fallback = newFallback()
	}
	var download func(cid.Cid, int, bool, bool) func(*flight)
	download = func(c cid.Cid, limit int, metadata, readGateway bool) func(*flight) {
		return func(f *flight) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			f.pipeline(ctx, c, func(publish func(blocks.Block) error) ([]blocks.Block, string, error) {
				bs, who, fetchErr := n.fetch(ctx, c, limit, readGateway, func(b blocks.Block) error {
					if (gateway != "" || warmHTTP) && c.Type() == cid.DagProtobuf {
						f.noteBlock(b)
					}
					if metadata && c.Equals(b.Cid()) {
						if image := logoRoot(b); image.Defined() {
							pool.launch(image, "early", false, download(image, earlyLimit, false, earlyLimit > maxBytes))
						} else if warmPaths != nil {
							warmPaths.early(b)
						}
					}
					return publish(b)
				})
				if fetchErr != nil && warmHTTP && f.origin != "demand" && c.Type() == cid.DagProtobuf {
					if restored, e := f.recoverFlat(ctx, fallback, c, limit, publish); e == nil {
						return restored, "filebase_http", nil
					}
				}
				return bs, who, fetchErr
			}, func(ctx context.Context, b blocks.Block) error { return put(ctx, cl, base, b) })
		}
	}
	mux := http.NewServeMux()
	if paths != nil {
		warmPaths = &pathWarmer{paths: paths, api: api, slots: make(chan struct{}, 4),
			store:  func(ctx context.Context, b blocks.Block) error { return put(ctx, cl, base, b) },
			launch: func(child cid.Cid) { pool.launch(child, "early", false, download(child, earlyLimit, false, true)) }}
		mux.Handle("POST /v1/resolve-path", warmPaths)
	}
	mux.HandleFunc("GET /v1/peers", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(n.peerStats())
	})
	handler := func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			CID, API      string
			Limit         int
			Hot, Metadata bool
		}
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048)).Decode(&req) != nil || req.API != api || req.Limit < 1 || len(req.CID) > 128 {
			http.Error(w, "invalid request", 400)
			return
		}
		c, err := cid.Decode(req.CID)
		if err != nil || !supported(c) {
			http.Error(w, "CID", 400)
			return
		}
		demand := r.URL.Path == "/v1/demand"
		limit := min(req.Limit, maxBytes)
		f, state := pool.start(c, demand, req.Hot, download(c, limit, !demand && req.Metadata, false))
		w.Header().Set("Content-Type", "application/json")
		if demand {
			m := map[string]any{"state": state}
			if f != nil {
				m["age_ms"] = time.Since(f.started).Milliseconds()
				m["written"] = f.bytes.Load()
			}
			json.NewEncoder(w).Encode(m)
			return
		}
		if f == nil {
			http.Error(w, state, 503)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-f.done:
		}
		if f.err != nil || f.writeErr != nil || f.bytes.Load() > int64(limit) {
			http.Error(w, "direct miss", 502)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"cid": req.CID, "blocks": f.count, "root_peer": f.peer, "fetch_ms": f.fetchTime.Milliseconds(), "total_ms": f.elapsed.Milliseconds(), "state": state})
	}
	mux.HandleFunc("POST /v1/warm", handler)
	mux.HandleFunc("POST /v1/demand", handler)
	if gateway == "" {
		return mux, nil, nil
	}
	limit, err := gatewayLimit()
	if err != nil {
		return nil, nil, err
	}
	public, err := newGateway(gateway, func(c cid.Cid, joinOnly bool) (*flight, string) {
		return pool.start(c, true, joinOnly, download(c, limit, true, true))
	})
	if err != nil {
		return nil, nil, err
	}
	if os.Getenv("ENABLE_UNIXFS_PATHS") == "1" {
		paths.load = newPaths(n, public).load
		public.paths = paths
	}
	if os.Getenv("ENABLE_FILEBASE_FALLBACK") == "1" {
		public.fallback = fallback
		public.fallback.log = public.log
		public.fallback.whole = os.Getenv("ENABLE_DAG_HTTP") == "1"
		public.fallback.leaf = os.Getenv("ENABLE_LEAF_FALLBACK") == "1"
		public.fallback.store = func(ctx context.Context, b blocks.Block) error { return put(ctx, cl, base, b) }
	}
	if path := os.Getenv("UNIFIED_SOCKET"); path != "" {
		mux.Handle("GET /ipfs/", public)
		return mux, UnifiedGateway(public, path, os.Getenv("IPFS_ACCELERATION_MODE") == "aggressive"), nil
	}
	return mux, public, nil
}

func supported(c cid.Cid) bool {
	p := c.Prefix()
	return p.MhType == 0x12 && p.MhLength == 32 && (c.Type() == cid.Raw || c.Type() == cid.DagProtobuf)
}

type flights struct {
	sync.Mutex
	active map[cid.Cid]*flight
}
type flight struct {
	ready              chan struct{}
	writeErr           error
	progressMu         sync.Mutex
	progress           []blocks.Block
	blocks             []blocks.Block
	done               chan struct{}
	started            time.Time
	bytes              atomic.Int64
	count              int
	err                error
	peer, origin       string
	elapsed, fetchTime time.Duration
}

// A disconnected caller must not cancel work that another reader needs.
func (p *flights) start(c cid.Cid, demand, hot bool, run func(*flight)) (*flight, string) {
	origin := "warm"
	if demand {
		origin = "demand"
	}
	return p.launch(c, origin, hot, run)
}
func (p *flights) launch(c cid.Cid, origin string, hot bool, run func(*flight)) (*flight, string) {
	demand := origin == "demand"
	p.Lock()
	defer p.Unlock()
	if f := p.active[c]; f != nil {
		return f, "join_" + f.origin
	}
	if demand && hot {
		return nil, "local_root"
	}
	if len(p.active) >= 6 || (!demand && len(p.active) >= 4) {
		return nil, "busy"
	}
	f := &flight{ready: make(chan struct{}), done: make(chan struct{}), started: time.Now(), origin: origin}
	p.active[c] = f
	go func() {
		run(f)
		// A non-pipelined task publishes its result only on completion.
		select {
		case <-f.ready:
		default:
			close(f.ready)
		}
		p.Lock()
		delete(p.active, c)
		close(f.done)
		p.Unlock()
	}()
	return f, "start"
}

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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ipfs/go-cid"

	"ipfs-accelerator/internal/pinning"
	"ipfs-accelerator/internal/retrieval"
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

func Handler(n *retrieval.Network, api string) (http.Handler, error) {
	private, _, err := Handlers(n, api, "")
	return private, err
}

// Handlers keeps the control socket and the read-only listener separate.

// demandHTTPRace keeps operator-configured launchpad upstreams in the cold-read
// race while honoring the gateway Filebase opt-out for caller-driven CIDs.
func demandHTTPRace(race *warmHTTPRace, allowFallbacks bool) *warmHTTPRace {
	if race == nil || allowFallbacks {
		return race
	}
	limited := *race
	limited.fallbacks = nil
	return &limited
}

func Handlers(n *retrieval.Network, api, gateway string) (http.Handler, http.Handler, error) {
	newTransport := func() *http.Transport {
		return &http.Transport{MaxConnsPerHost: 8, IdleConnTimeout: 30 * time.Second}
	}
	tr, pinTr := newTransport(), newTransport()
	base := strings.TrimSuffix(api, "/")
	if path, yes := strings.CutPrefix(base, "unix://"); yes && filepath.IsAbs(path) {
		dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", path)
		}
		tr.DialContext = dial
		pinTr.DialContext = dial
		base = "http://localhost"
	} else {
		u, e := url.Parse(base)
		if e != nil || u.Scheme != "http" || !localKuboHost(u.Hostname()) || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return nil, nil, errors.New("Kubo must be a private unix socket or HTTP loopback or approved docker0 IP:port")
		}
	}
	cl := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	pinCl := &http.Client{Transport: pinTr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	earlyLimit, err := fileLimit("IMAGE_PREFETCH_MB", 8<<20)
	if err != nil {
		return nil, nil, err
	}
	var paths *pathReader
	if os.Getenv("ENABLE_UNIXFS_PATHS") == "1" {
		paths = newPaths(n, nil)
	}
	limit := maxBytes
	if gateway != "" {
		limit, err = gatewayLimit()
		if err != nil {
			return nil, nil, err
		}
	}
	cacheCfg, err := copycatConfigFromEnv()
	if err != nil {
		return nil, nil, err
	}
	cacheCfg.fileLimit = limit
	warmRace, err := warmHTTPRaceFromEnv()
	if err != nil {
		return nil, nil, err
	}
	obs := newObservations()
	pool := &flights{obs: obs, active: make(map[cid.Cid]*flight), copycat: cacheCfg}
	pins := pinning.NewManager(pinCl, base, func(name string) {
		if obs != nil {
			obs.pinEvents.WithLabelValues(name).Inc()
		}
	})
	pool.pins = pins
	var warmPaths *pathWarmer
	var fallback *rawFallback
	warmDAGHTTP := os.Getenv("ENGINE_WARM_DAG_HTTP") == "1"
	if warmDAGHTTP || (gateway != "" && os.Getenv("ENABLE_FILEBASE_FALLBACK") == "1") {
		fallback = newFallback()
		delay, err := fallbackDelayFromEnv()
		if err != nil {
			return nil, nil, err
		}
		fallback.delay = delay
	}
	var download func(downloadSpec) func(*flight)
	download = func(spec downloadSpec) func(*flight) {
		c, limit, metadata, readGateway, upstream := spec.CID, spec.Limit, spec.Metadata, spec.ReadGateway, spec.Upstream
		var pin *pinning.Flight
		if spec.Pin {
			pin = pins.Start(c, false)
		}
		return func(f *flight) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			transfer := retrieval.NewTransferStats()
			ctx = retrieval.WithTransferStats(ctx, transfer)
			f.transferStats = transfer
			f.httpTransfers = newHTTPTransferStats()
			ctx = withHTTPTransferStats(ctx, f.httpTransfers)
			f.pipeline(ctx, c, func(publish func(blocks.Block) error) ([]blocks.Block, string, error) {
				observe := func(b blocks.Block) error {
					select {
					case <-f.ready:
						return errWritebackClosed
					default:
					}
					if (gateway != "" || warmDAGHTTP) && c.Type() == cid.DagProtobuf {
						f.noteBlock(b)
					}
					if metadata && c.Equals(b.Cid()) {
						if image := logoRoot(b); image.Defined() {
							level := pool.current(f)
							origin := "early"
							if level < confirmed {
								origin = level.String()
							}
							pool.launchPriority(image, origin, level, false, download(downloadSpec{CID: image, Limit: earlyLimit, ReadGateway: earlyLimit > maxBytes, Upstream: upstream, Pin: spec.Pin}))
						} else if warmPaths != nil && pool.current(f) >= confirmed {
							warmPaths.early(b)
						}
					}
					return publish(b)
				}
				transportRace := warmRace
				if f.origin == "demand" {
					transportRace = demandHTTPRace(warmRace, os.Getenv("ENABLE_FILEBASE_FALLBACK") == "1")
				}
				bs, who, fetchErr := raceTransports(ctx, transportRace, upstream, f.origin == "demand" && upstream == "", c, limit,
					func(raceCtx context.Context, racePublish func(blocks.Block) error) ([]blocks.Block, string, error) {
						return fetchVerified(n, raceCtx, c, limit, readGateway, racePublish)
					}, observe)
				if fetchErr != nil && warmDAGHTTP && f.origin != "demand" && c.Type() == cid.DagProtobuf {
					if restored, e := f.recoverFlat(ctx, fallback, c, limit, publish); e == nil {
						return restored, "filebase_http", nil
					}
				}
				return bs, who, fetchErr
			}, func(ctx context.Context, b blocks.Block) error { return put(ctx, cl, base, b) })
			if spec.Pin && f.err == nil && f.writeErr == nil {
				pins.Supervise(c, pin)
			}
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tasks", pool.tasks(download, earlyLimit))
	mux.HandleFunc("POST /v1/pin", pins.Handler(supported))
	mux.Handle("GET /v1/metrics", pool.obs.handler)
	if paths != nil {
		warmPaths = &pathWarmer{paths: paths, api: api, slots: make(chan struct{}, 4),
			store: func(ctx context.Context, b blocks.Block) error { return put(ctx, cl, base, b) },
			launch: func(child cid.Cid) {
				pool.launch(child, "early", false, download(downloadSpec{CID: child, Limit: earlyLimit, ReadGateway: true}))
			}}
		mux.Handle("POST /v1/resolve-path", warmPaths)
	}
	mux.HandleFunc("GET /v1/want-signals", func(w http.ResponseWriter, r *http.Request) {
		waitMS, err := strconv.Atoi(r.URL.Query().Get("wait_ms"))
		if err != nil {
			waitMS = 0
		}
		waitMS = max(0, min(1000, waitMS))
		limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
		if err != nil {
			limit = 128
		}
		limit = max(1, min(512, limit))
		signals := n.WaitWants(r.Context(), time.Duration(waitMS)*time.Millisecond, limit)
		if signals == nil {
			signals = []retrieval.WantSignal{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"enabled": n.WantFeedEnabled(), "dropped": n.WantDropped(), "filtered": n.WantFiltered(), "signals": signals,
		})
	})
	mux.HandleFunc("GET /v1/peers", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(n.PeerStats())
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
		f, state := pool.start(c, demand, req.Hot, download(downloadSpec{CID: c, Limit: limit, Metadata: !demand && req.Metadata, Pin: !demand}))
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
		pinStateText, pinPending := pinning.State(pins.Current(c))
		json.NewEncoder(w).Encode(map[string]any{"cid": req.CID, "blocks": f.count, "root_peer": f.peer, "fetch_ms": f.fetchTime.Milliseconds(), "total_ms": f.elapsed.Milliseconds(), "state": state, "pin_state": pinStateText, "pin_pending": pinPending})
	}
	mux.HandleFunc("POST /v1/warm", handler)
	mux.HandleFunc("POST /v1/demand", handler)
	if gateway == "" {
		return mux, nil, nil
	}
	public, err := newGateway(gateway, func(c cid.Cid, joinOnly bool) (*flight, string) {
		return pool.start(c, true, joinOnly, download(downloadSpec{CID: c, Limit: limit, Metadata: true, ReadGateway: true}))
	})
	if err != nil {
		return nil, nil, err
	}
	public.obs = pool.obs
	if os.Getenv("ENABLE_UNIXFS_PATHS") == "1" {
		paths.load = newPaths(n, public).load
		public.paths = paths
	}
	if os.Getenv("ENABLE_FILEBASE_FALLBACK") == "1" {
		public.fallback = fallback
		public.fallback.log = public.log
		public.fallback.wholeLimit = public.limit
		public.fallback.whole = os.Getenv("ENABLE_DAG_HTTP") == "1"
		public.fallback.leaf = os.Getenv("ENABLE_LEAF_FALLBACK") == "1"
		public.fallback.store = func(ctx context.Context, b blocks.Block) error { return put(ctx, cl, base, b) }
	}
	if path := os.Getenv("UNIFIED_SOCKET"); path != "" {
		public.pinata = pinataFallback(path)
		if public.pinata != nil {
			public.pinata.log = public.log
			public.pinata.whole = public.fallback != nil && public.fallback.whole
			public.pinata.wholeLimit = public.limit
			public.pinata.store = func(ctx context.Context, b blocks.Block) error { return put(ctx, cl, base, b) }
		}
		mux.HandleFunc("GET /ipfs/", func(w http.ResponseWriter, r *http.Request) {
			public.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), previewRequest{}, true)))
		})
		return mux, pool.obs.observe(UnifiedGateway(public, path, os.Getenv("IPFS_ACCELERATION_MODE") == "aggressive")), nil
	}
	return mux, pool.obs.observe(public), nil
}

func fetchVerified(n *retrieval.Network, ctx context.Context, c cid.Cid, limit int, gateway bool, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	if gateway {
		return n.FetchGateway(ctx, c, limit, publish)
	}
	return n.Fetch(ctx, c, limit, publish)
}

func supported(c cid.Cid) bool {
	return retrieval.Supported(c)
}

type flights struct {
	obs  *observations
	pins *pinning.Manager
	sync.Mutex
	active      map[cid.Cid]*flight
	recentHot   []recentFlight
	recentLow   []recentFlight
	retainedHot int64
	retainedLow int64
	retained    int64
	copycat     copycatCacheConfig
}
type flight struct {
	priority     priority
	ready        chan struct{}
	writeErr     error
	progressMu   sync.Mutex
	progress     []blocks.Block
	blocks       []blocks.Block
	done         chan struct{}
	started      time.Time
	readyAt      atomic.Int64
	bytes        atomic.Int64
	count        int
	err          error
	peer, origin string
	// Set when any non-speculative producer joined, including a low-priority chain retry.
	hotEvidence        bool
	elapsed, fetchTime time.Duration
	transferStats      *retrieval.TransferStats
	httpTransfers      *httpTransferStats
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
	return p.launchPriority(c, origin, priorityFor(origin), hot, run)
}

// launchPriority separates observability origin from scheduling priority. A
// metadata-derived image keeps the "early" origin but inherits its parent
// flight's priority because it is already on that request's critical path.
func (p *flights) launchPriority(c cid.Cid, origin string, level priority, hot bool, run func(*flight)) (*flight, string) {
	demand := level == demandPriority
	count := func(result string) {
		if p.obs != nil {
			p.obs.admissions.WithLabelValues(level.String(), result).Inc()
		}
	}
	p.Lock()
	defer p.Unlock()
	if f := p.active[c]; f != nil {
		count("join")
		if origin != "speculative" {
			f.hotEvidence = true
		}
		if level > f.priority {
			if p.obs != nil {
				p.obs.promotions.WithLabelValues(f.priority.String(), level.String()).Inc()
				p.obs.active.WithLabelValues(f.priority.String()).Dec()
				p.obs.active.WithLabelValues(level.String()).Inc()
			}
			f.priority = level
		}
		return f, "join_" + f.origin
	}
	if f, tier := p.lookupTier(c, time.Now(), origin != "speculative"); f != nil {
		count(tier)
		return f, "recent"
	}
	if demand && hot {
		count("local_root")
		return nil, "local_root"
	}
	if p.full(level) {
		count("busy")
		return nil, "busy"
	}
	count("start")
	if p.obs != nil {
		p.obs.active.WithLabelValues(level.String()).Inc()
	}
	f := &flight{priority: level, ready: make(chan struct{}), done: make(chan struct{}), started: time.Now(), origin: origin, hotEvidence: origin != "speculative"}
	p.active[c] = f
	go func() {
		run(f)
		// A non-pipelined task publishes its result only on completion.
		select {
		case <-f.ready:
		default:
			f.readyAt.Store(time.Now().UnixNano())
			close(f.ready)
		}
		p.Lock()
		if p.obs != nil {
			p.obs.active.WithLabelValues(f.priority.String()).Dec()
			result := directResult(f.err)
			if f.writeErr != nil && f.err == nil {
				result = "write_failed"
			}
			p.obs.finishes.WithLabelValues(level.String(), result).Inc()
		}
		p.remember(c, f, time.Now())
		delete(p.active, c)
		close(f.done)
		p.Unlock()
	}()
	return f, "start"
}

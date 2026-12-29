package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

type acquire func(cid.Cid, bool) (*flight, string)
type gatewayReader struct {
	verified                            []verifiedFile
	verifiedBytes                       int
	paths                               *pathReader
	limit                               int
	mu                                  sync.Mutex
	active                              map[cid.Cid]*sharedRead
	slots                               chan struct{}
	fastSlots                           chan struct{}
	failures                            map[cid.Cid]recentFailure
	base                                string
	client                              *http.Client
	acquire                             acquire
	warmEvidence                        func(cid.Cid, time.Time) bool
	copycat                             copycatCacheConfig
	deadline                            time.Duration
	queueBudget                         time.Duration
	obs                                 *observations
	jobs, coldJobs, fastJobs, followers int
	log                                 *slog.Logger
}

func newGateway(base string, start acquire) (*gatewayReader, error) {
	limit, err := gatewayLimit()
	if err != nil {
		return nil, err
	}
	u, e := url.Parse(base)
	if e != nil || u.Scheme != "http" || !localKuboHost(u.Hostname()) || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return nil, errors.New("invalid local Kubo gateway")
	}
	readCap := min(maxReadJobs, (96<<20)/limit)
	maxConns := max(24, 2*readCap)
	cl := &http.Client{Transport: &http.Transport{MaxConnsPerHost: maxConns, MaxIdleConnsPerHost: 16, IdleConnTimeout: 30 * time.Second, DisableCompression: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	cacheCfg, err := copycatConfigFromEnv()
	if err != nil {
		return nil, err
	}
	deadline, err := gatewayDeadlineFromEnv()
	if err != nil {
		return nil, err
	}
	queueBudget, err := gatewayQueueBudgetFromEnv()
	if err != nil {
		return nil, err
	}
	return &gatewayReader{limit: limit, slots: make(chan struct{}, readCap), fastSlots: make(chan struct{}, readCap), failures: make(map[cid.Cid]recentFailure), active: make(map[cid.Cid]*sharedRead), base: base, client: cl, acquire: start, copycat: cacheCfg, deadline: deadline, queueBudget: queueBudget, log: slog.New(slog.NewJSONHandler(os.Stdout, nil))}, nil
}

// Fetch already verified every hash and checked DAG reachability. Preserve link
// order and multiplicity when a UnixFS file reuses the same child block.
func fileBytes(root cid.Cid, bs []blocks.Block) ([]byte, error) {
	return fileBytesLimit(root, bs, maxBytes)
}
func fileBytesLimit(root cid.Cid, bs []blocks.Block, limit int) ([]byte, error) {
	var out bytes.Buffer
	if err := walkFile(root, bs, limit, &out); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func fileSizeWithinLimit(root cid.Cid, bs []blocks.Block, limit int) bool {
	return walkFile(root, bs, limit, nil) == nil
}

func walkFile(root cid.Cid, bs []blocks.Block, limit int, out *bytes.Buffer) error {
	byID := make(map[cid.Cid]blocks.Block, len(bs))
	for _, b := range bs {
		byID[b.Cid()] = b
	}
	written, visits := 0, 0
	bad := errors.New("invalid UnixFS file")
	write := func(data []byte) {
		written += len(data)
		if out != nil {
			out.Write(data)
		}
	}
	var appendNode func(cid.Cid, int) error
	appendNode = func(c cid.Cid, depth int) error {
		visits++
		b := byID[c]
		if b == nil || depth > 8 || visits > 512 {
			return bad
		}
		start := written
		data := b.RawData()
		if c.Type() == cid.Raw {
			if len(data) > limit-start {
				return bad
			}
			write(data)
			return nil
		}
		nd, err := dag.DecodeProtobuf(data)
		if err != nil {
			return bad
		}
		fs, err := unixfs.FSNodeFromBytes(nd.Data())
		if err != nil || (fs.Type() != unixfs.TFile && fs.Type() != unixfs.TRaw) || fs.FileSize() > uint64(limit-start) || len(fs.Data()) > limit-start || len(fs.BlockSizes()) != len(nd.Links()) {
			return bad
		}
		write(fs.Data())
		for i, l := range nd.Links() {
			before := written
			if appendNode(l.Cid, depth+1) != nil || uint64(written-before) != fs.BlockSizes()[i] {
				return bad
			}
		}
		if uint64(written-start) != fs.FileSize() {
			return bad
		}
		return nil
	}
	return appendNode(root, 0)
}

type gatewayReply struct {
	data   []byte
	status int
	stream *handoff
}

func gatewayDeadlineFromEnv() (time.Duration, error) {
	n, err := envBoundedInt("GATEWAY_READ_DEADLINE_MS", 5000, 500, 10000)
	return time.Duration(n) * time.Millisecond, err
}

func gatewayQueueBudgetFromEnv() (time.Duration, error) {
	n, err := envBoundedInt("GATEWAY_READ_QUEUE_MS", 1500, 150, 4000)
	return time.Duration(n) * time.Millisecond, err
}

func (g *gatewayReader) native(ctx context.Context, c cid.Cid) gatewayReply {
	fail := gatewayReply{status: 502}
	up, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, cancel)
	var res *http.Response
	transferred := false
	defer func() {
		if !transferred {
			stop()
			cancel()
			if res != nil {
				res.Body.Close()
			}
		}
	}()
	transfer := func(p []byte) gatewayReply {
		if !stop() {
			return fail
		}
		transferred = true
		return gatewayReply{status: 200, stream: &handoff{res: res, prefix: p, cancel: cancel}}
	}
	req, err := http.NewRequestWithContext(up, "GET", g.base+"/ipfs/"+c.String(), nil)
	if err != nil {
		return fail
	}
	res, err = g.client.Do(req)
	if err != nil {
		return fail
	}
	if res.Header.Get("Content-Range") != "" {
		return fail
	}
	if res.StatusCode != 200 {
		if res.StatusCode == 404 || res.StatusCode == 410 || res.StatusCode == 429 || res.StatusCode == 504 {
			fail.status = res.StatusCode
		}
		return fail
	}
	if res.ContentLength > int64(g.limit) {
		return transfer(nil)
	}
	var data []byte
	if res.ContentLength >= 0 {
		data = make([]byte, res.ContentLength)
		_, err = io.ReadFull(res.Body, data)
	} else {
		data, err = io.ReadAll(io.LimitReader(res.Body, int64(g.limit)+1))
	}
	if err != nil || res.Trailer.Get("X-Stream-Error") != "" {
		return fail
	}
	if len(data) > g.limit {
		return transfer(data)
	}
	if c.Type() == cid.Raw {
		got, e := c.Prefix().Sum(data)
		if e != nil || !got.Equals(c) {
			return fail
		}
	}
	return gatewayReply{data: data, status: 200}
}

func (g *gatewayReader) negativeRetryAfter(c cid.Cid) time.Duration {
	g.mu.Lock()
	retry := g.failures[c].retry
	g.mu.Unlock()
	d := time.Until(retry)
	if d < time.Second {
		return time.Second
	}
	return d
}

func (g *gatewayReader) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" && r.Method != "HEAD" {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "read only", 405)
		return
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/ipfs/")
	parts, valid := safeSegments(key)
	if !ok || !valid || (len(parts) > 1 && g.paths == nil) || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" || r.ContentLength != 0 {
		http.NotFound(w, r)
		return
	}
	c, err := cid.Decode(parts[0])
	if err != nil || !supported(c) {
		http.Error(w, "unsupported CID", 400)
		return
	}
	t := time.Now()
	if len(parts) > 1 {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		child, status := g.paths.resolve(ctx, c, parts[1:])
		cancel()
		g.log.Info("unixfs_path", "root", c.String(), "depth", len(parts)-1, "status", status, "resolve_ms", time.Since(t).Milliseconds())
		if status != 200 {
			http.Error(w, http.StatusText(status), status)
			return
		}
		c = child
		w.Header().Set("X-Resolved-Cid", c.String())
	}
	j, joined, reason := g.admitRead(c)
	if j == nil {
		g.log.Info("gateway_reject", "cid", c.String(), "reason", reason)
		retryAfter := time.Second
		if reason == "retry_later" {
			retryAfter = g.negativeRetryAfter(c)
		}
		w.Header().Set("Retry-After", strconv.FormatInt(int64(math.Ceil(retryAfter.Seconds())), 10))
		http.Error(w, reason, http.StatusServiceUnavailable)
		return
	}
	defer g.leave(c, j)
	select {
	case <-r.Context().Done():
		g.log.Info("gateway_cancel", "cid", c.String(), "shared", joined, "wait_ms", time.Since(t).Milliseconds())
		return
	case <-j.done:
	}
	reply := j.result
	state, winner, written, age := reply.state, reply.winner, reply.written, reply.age
	g.mu.Lock()
	fastLane := j.fast
	g.mu.Unlock()
	lane := "cold"
	if fastLane {
		lane = "fast"
	}
	h := w.Header()
	h.Set("X-Accelerator-Lane", lane)
	h.Set("X-Accelerator-Flight", state)
	h.Set("X-Accelerator-Winner", winner)
	h.Set("X-Accelerator-Bitswap", reply.direct)
	h.Set("X-Accelerator-Written", strconv.FormatInt(written, 10))
	h.Set("X-Accelerator-Age", strconv.FormatInt(age, 10))
	h.Set("X-Accelerator-Deadline-Ms", strconv.FormatInt(g.deadline.Milliseconds(), 10))
	h.Set("X-Accelerator-Queue-Ms", strconv.FormatInt(reply.queueMS, 10))
	if reply.warmLeadSet {
		h.Set("X-Accelerator-Warm-Lead-Ms", strconv.FormatInt(reply.warmLeadMS, 10))
	}
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "default-src 'none'; sandbox")
	fetchMS := time.Since(t).Milliseconds()
	taskMS := time.Since(j.started).Milliseconds()
	stats := &responseStats{ResponseWriter: w}
	w = stats
	defer func() {
		var warmLead any
		if reply.warmLeadSet {
			warmLead = reply.warmLeadMS
		}
		g.log.Info("gateway_read", "cid", c.String(), "shared", joined, "lane", lane, "queue_ms", reply.queueMS, "task_ms", taskMS, "flight", state, "winner", winner, "bitswap", reply.direct, "written", written, "age_ms", age, "deadline_ms", g.deadline.Milliseconds(), "warm_lead_ms", warmLead, "fetch_status", reply.status, "bytes", len(reply.data), "fetch_ms", fetchMS, "status", stats.status, "sent", stats.sent, "write_failed", stats.failed, "canceled", r.Context().Err() != nil, "total_ms", time.Since(t).Milliseconds())
	}()
	if reply.stream != nil {
		g.streamKubo(stats, r, "/ipfs/"+c.String(), reply.stream)
		return
	}
	if reply.status == 503 {
		w.Header().Set("Retry-After", "1")
	}
	if reply.status != 200 {
		http.Error(w, http.StatusText(reply.status), reply.status)
		return
	}
	w.Header().Set("X-UnixFS-Size", strconv.Itoa(len(reply.data)))
	typ := http.DetectContentType(reply.data)
	if len(reply.data) <= 1<<20 && json.Valid(reply.data) {
		typ = "application/json"
	}
	h.Set("Content-Type", typ)
	h.Set("ETag", strconv.Quote(c.String()))
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(reply.data))
}

type sharedRead struct {
	done     chan struct{}
	started  time.Time
	cancel   context.CancelFunc
	readers  int
	reserved bool
	queued   bool
	fast     bool
	lane     chan struct{}
	wake     chan struct{}
	result   readResult
}
type readResult struct {
	gatewayReply
	winner, state, direct string
	written, age          int64
	queueMS, warmLeadMS   int64
	warmLeadSet           bool
}

// Bound independent cold retrieval and reused warm payload assembly in
// separate lanes. Followers reuse a payload and cannot consume a new CID's
// reservation.
const (
	maxReadJobs      = 24
	maxReadFollowers = 128
)

func (g *gatewayReader) admit(c cid.Cid) (*sharedRead, bool, string) {
	return g.admitRead(c)
}

func (g *gatewayReader) countReadAdmission(result string) {
	if g.obs != nil {
		g.obs.readAdmissions.WithLabelValues(result).Inc()
	}
}

func (g *gatewayReader) observeReaders() {
	if g.obs == nil {
		return
	}
	g.obs.readers.WithLabelValues("jobs").Set(float64(g.jobs))
	g.obs.readers.WithLabelValues("followers").Set(float64(g.followers))
	g.obs.readers.WithLabelValues("reserved").Set(float64(len(g.slots) + len(g.fastSlots)))
	g.obs.readers.WithLabelValues("capacity").Set(float64(cap(g.slots) + cap(g.fastSlots)))
}

// fastEvidence is called with g.mu held.
func (g *gatewayReader) fastEvidence(c cid.Cid, now time.Time) bool {
	if g.warmEvidence != nil {
		if g.warmEvidence(c, now) {
			return true
		}
	} else if g.acquire != nil {
		// Tests and diagnostics may not have a read-only probe. Fall back to the
		// real acquire hook there; production uses warmEvidence and does not pay
		// the admission-count or cache-renewal cost twice.
		if warm, _ := g.acquire(c, true); warm != nil {
			return true
		}
	}
	return g.cachedFileLocked(c, now) != nil
}

func (g *gatewayReader) admitRead(c cid.Cid) (*sharedRead, bool, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	fast := g.fastEvidence(c, now)
	if j := g.active[c]; j != nil {
		if fast && !j.fast && j.queued && !j.reserved && g.fastSlots != nil {
			j.fast = true
			j.lane = g.fastSlots
			g.coldJobs--
			g.fastJobs++
			if j.wake != nil {
				select {
				case j.wake <- struct{}{}:
				default:
				}
			}
		}
		if g.followers >= maxReadFollowers {
			g.countReadAdmission("followers_full")
			return nil, false, "followers_full"
		}
		g.followers++
		j.readers++
		g.observeReaders()
		g.countReadAdmission("join")
		return j, true, ""
	}
	// Warm and cached work must not wait behind cold network retrieval. It gets
	// an isolated lane and also bypasses a stale negative entry: new verified
	// evidence is a stronger signal than the last miss.
	if !fast && now.Before(g.failures[c].retry) {
		g.countReadAdmission("retry_later")
		return nil, false, "retry_later"
	}
	if fast {
		if g.fastJobs >= maxReadJobs+maxQueuedReads {
			g.countReadAdmission("queue_full")
			return nil, false, "queue_full"
		}
		g.fastJobs++
	} else {
		if g.coldJobs >= maxReadJobs+maxQueuedReads {
			g.countReadAdmission("queue_full")
			return nil, false, "queue_full"
		}
		g.coldJobs++
	}
	g.jobs++
	ctx, cancel := context.WithTimeout(context.Background(), g.deadline)
	lane := g.slots
	if fast && g.fastSlots != nil {
		lane = g.fastSlots
	}
	reserved := false
	select {
	case lane <- struct{}{}:
		reserved = true
	default:
	}
	j := &sharedRead{done: make(chan struct{}), started: time.Now(), cancel: cancel, readers: 1, reserved: reserved, queued: !reserved, fast: fast, lane: lane, wake: make(chan struct{}, 1)}
	g.active[c] = j
	g.observeReaders()
	if fast {
		g.countReadAdmission("fast_start")
	} else {
		g.countReadAdmission("start")
	}
	go g.runRead(ctx, c, j)
	return j, false, ""
}
func (g *gatewayReader) leave(c cid.Cid, j *sharedRead) {
	g.mu.Lock()
	defer g.mu.Unlock()
	j.readers--
	if j.readers > 0 {
		g.followers--
		g.observeReaders()
		return
	}
	j.result.stream.discard()
	g.jobs--
	if j.fast {
		g.fastJobs--
	} else {
		g.coldJobs--
	}
	if j.reserved {
		lane := j.lane
		if lane == nil {
			lane = g.slots
		}
		<-lane
	}
	g.observeReaders()
	if g.active[c] == j {
		delete(g.active, c)
		j.cancel() // The independent, bounded Bitswap flight may still fill Kubo.
	}
}
func (g *gatewayReader) fetch(ctx context.Context, c cid.Cid, demandTimes ...time.Time) readResult {
	return g.fetchMode(ctx, c, true, demandTimes...)
}

func (g *gatewayReader) fetchMode(ctx context.Context, c cid.Cid, allowCold bool, demandTimes ...time.Time) (out readResult) {
	started := time.Now()
	demandAt := started
	if len(demandTimes) != 0 {
		demandAt = demandTimes[0]
	}
	out.winner = "none"
	out.direct = "not_started"
	out.status = 502
	if body := g.cachedFile(c, time.Now()); body != nil {
		out.gatewayReply = gatewayReply{status: 200, data: body}
		out.state = "recent_http"
		out.winner = "cache"
		return
	}
	var peer <-chan struct{}
	var f *flight
	var grace <-chan time.Time
	warmCounted := false
	launch := func(joinOnly bool) {
		f, out.state = g.acquire(c, joinOnly)
		if f != nil {
			out.direct = "pending"
			peer = f.ready
			if peer == nil {
				peer = f.done
			}
			if out.state == "recent" || strings.HasPrefix(out.state, "join_") {
				if readyNS := f.readyAt.Load(); readyNS != 0 {
					out.warmLeadMS = demandAt.Sub(time.Unix(0, readyNS)).Milliseconds()
					out.warmLeadSet = true
				}
				if g.obs != nil && !warmCounted {
					warmCounted = true
					readiness := "pending"
					select {
					case <-f.ready:
						readiness = "ready"
					default:
					}
					g.obs.warmJoins.WithLabelValues(out.state, readiness).Inc()
				}
			}
			out.written = f.bytes.Load()
			out.age = time.Since(f.started).Milliseconds()
		} else if out.state == "busy" {
			out.direct = "busy"
		} else if joinOnly {
			out.state = "kubo_first"
			grace = time.After(5 * time.Millisecond)
		}
	}
	directReady := func() bool {
		peer = nil
		out.direct = directResult(f.err)
		if readyNS := f.readyAt.Load(); readyNS != 0 && strings.HasPrefix(out.state, "join_") {
			out.warmLeadMS = demandAt.Sub(time.Unix(0, readyNS)).Milliseconds()
			out.warmLeadSet = true
		}
		if f.err == nil {
			body, e := fileBytesLimit(c, f.blocks, g.limit)
			if e == nil {
				out.gatewayReply = gatewayReply{data: body, status: 200}
				out.winner = "bitswap"
				if f.peer == "kubo-local" {
					out.winner = "kubo"
				} else if f.peer == "kubo-network" {
					out.winner = "kubo_network"
				} else if strings.HasPrefix(f.peer, "http:fallback-") {
					out.winner = "filebase"
				} else if strings.HasPrefix(f.peer, "http:upstream") {
					out.winner = "upstream"
				} else if strings.HasPrefix(f.peer, "union:") {
					out.winner = "union"
				}
				if out.state == "recent" {
					out.winner = "cache"
				}
				return true
			}
			out.direct = "assembly_failed"
		}

		return false
	}
	launch(true)
	if out.state == "recent" && f != nil && directReady() {
		return
	}
	native := make(chan gatewayReply)
	go func() {
		r := g.native(ctx, c)
		select {
		case native <- r:
		case <-ctx.Done():
			r.stream.discard()
		}
	}()
	for {
		if native == nil && peer == nil && grace == nil {
			return
		}
		select {
		case <-ctx.Done():
			if g.obs != nil {
				g.obs.deadline504.WithLabelValues(out.state, out.direct).Inc()
			}
			out.gatewayReply = gatewayReply{status: 504}
			return
		case r := <-native:
			native = nil
			out.gatewayReply = r
			if r.status == 200 {
				out.winner = "kubo"
				if r.stream != nil {
					out.winner = "kubo_stream"
				}
				return
			}

			if grace != nil {
				grace = nil
				if allowCold {
					launch(false)
				}
			}
		case <-grace:
			grace = nil
			if allowCold {
				launch(false)
			}
		case <-peer:
			if directReady() {
				return
			}
		}
	}
}

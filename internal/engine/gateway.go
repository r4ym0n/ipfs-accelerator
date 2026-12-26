package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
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
	verified        []verifiedFile
	verifiedBytes   int
	paths           *pathReader
	limit           int
	mu              sync.Mutex
	active          map[cid.Cid]*sharedRead
	slots           chan struct{}
	failures        map[cid.Cid]recentFailure
	pinata          *rawFallback
	fallback        *rawFallback
	base            string
	client          *http.Client
	acquire         acquire
	copycat         copycatCacheConfig
	deadline        time.Duration
	obs             *observations
	jobs, followers int
	log             *slog.Logger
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
	cl := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 24, MaxIdleConnsPerHost: 16, IdleConnTimeout: 30 * time.Second, DisableCompression: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	cacheCfg, err := copycatConfigFromEnv()
	if err != nil {
		return nil, err
	}
	deadline, err := gatewayDeadlineFromEnv()
	if err != nil {
		return nil, err
	}
	return &gatewayReader{limit: limit, slots: make(chan struct{}, min(maxReadJobs, (96<<20)/limit)), failures: make(map[cid.Cid]recentFailure), active: make(map[cid.Cid]*sharedRead), base: base, client: cl, acquire: start, copycat: cacheCfg, deadline: deadline, log: slog.New(slog.NewJSONHandler(os.Stdout, nil))}, nil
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
	j, joined, reason := g.admitRead(c, r.Context().Value(previewRequest{}) == true)
	if j == nil {
		g.log.Info("gateway_reject", "cid", c.String(), "reason", reason)
		w.Header().Set("Retry-After", "1")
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
	h := w.Header()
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
		g.log.Info("gateway_read", "cid", c.String(), "shared", joined, "queue_ms", reply.queueMS, "task_ms", taskMS, "flight", state, "winner", winner, "bitswap", reply.direct, "written", written, "age_ms", age, "deadline_ms", g.deadline.Milliseconds(), "warm_lead_ms", warmLead, "fetch_status", reply.status, "bytes", len(reply.data), "fetch_ms", fetchMS, "status", stats.status, "sent", stats.sent, "write_failed", stats.failed, "canceled", r.Context().Err() != nil, "total_ms", time.Since(t).Milliseconds())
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
	result   readResult
}
type readResult struct {
	gatewayReply
	winner, state, direct string
	written, age          int64
	queueMS, warmLeadMS   int64
	warmLeadSet           bool
}

// Reserve up to 24 independent payloads, including files still being sent.
// Followers reuse a payload and cannot consume a new CID's reservation.
const (
	maxReadJobs      = 24
	maxReadFollowers = 128
)

func (g *gatewayReader) admit(c cid.Cid) (*sharedRead, bool, string) {
	return g.admitRead(c, false)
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
	g.obs.readers.WithLabelValues("reserved").Set(float64(len(g.slots)))
	g.obs.readers.WithLabelValues("capacity").Set(float64(cap(g.slots)))
}

func (g *gatewayReader) admitRead(c cid.Cid, preview bool) (*sharedRead, bool, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if j := g.active[c]; j != nil {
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
	if time.Now().Before(g.failures[c].retry) {
		g.countReadAdmission("retry_later")
		return nil, false, "retry_later"
	}
	if g.jobs >= maxReadJobs+maxQueuedReads {
		g.countReadAdmission("queue_full")
		return nil, false, "queue_full"
	}
	g.jobs++
	ctx, cancel := context.WithTimeout(context.Background(), g.deadline)
	if preview {
		ctx = context.WithValue(ctx, previewRequest{}, true)
	}
	reserved := false
	select {
	case g.slots <- struct{}{}:
		reserved = true
	default:
	}
	j := &sharedRead{done: make(chan struct{}), started: time.Now(), cancel: cancel, readers: 1, reserved: reserved, queued: !reserved}
	g.active[c] = j
	g.observeReaders()
	g.countReadAdmission("start")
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
	if j.reserved {
		<-g.slots
	}
	g.observeReaders()
	if g.active[c] == j {
		delete(g.active, c)
		j.cancel() // The independent, bounded Bitswap flight may still fill Kubo.
	}
}
func (g *gatewayReader) fetch(ctx context.Context, c cid.Cid, demandTimes ...time.Time) (out readResult) {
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
	var grace, delay <-chan time.Time
	var retry <-chan struct{}
	var fallback <-chan []byte
	fallbackTried := map[string]bool{}
	warmCounted := false
	retried := false
	retrying := false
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
		retrying = false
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
				if f.peer == "filebase_http" {
					out.winner = "filebase"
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
	var pinDelay <-chan time.Time
	var pinResult <-chan []byte
	fallbackStarted, pinStarted := false, false
	if g.pinata != nil && !g.pinata.stopped.Load() && ctx.Value(previewRequest{}) != true {
		pinDelay = time.After(remainingHedge(g.pinata.delay, f, time.Now()))
	}
	startPin := func() {
		pinDelay = nil
		pinStarted = true
		ch := make(chan []byte, 1)
		pinResult = ch
		if g.obs != nil {
			g.obs.fallbackTriggered.WithLabelValues("pinata").Inc()
		}
		var pinPlan *flatPlan
		if f != nil && g.pinata.whole {
			pinPlan = f.planFile(c, g.limit)
		}
		go func() {
			data, reason := g.pinata.read(ctx, c, pinPlan)
			if g.obs != nil {
				g.obs.fallbackResults.WithLabelValues("pinata", reason).Inc()
			}
			g.log.Info("gateway_pinata_raw", "cid", c.String(), "result", reason, "elapsed_ms", time.Since(started).Milliseconds())
			ch <- data
		}()
	}
	if g.fallback != nil && !g.fallback.stopped.Load() {
		delay = time.After(remainingHedge(g.fallback.delay, f, time.Now()))
	}
	hedge := func() {
		if g.fallback == nil || g.fallback.stopped.Load() {
			return
		}
		target := c
		var partial []blocks.Block
		var plan *flatPlan
		if f != nil && g.fallback.whole {
			plan = f.planFile(c, g.limit)
		}
		if f != nil && (f.bytes.Load() > 0 || plan != nil) {
			if g.fallback.leaf {
				target, partial = f.lastLeaf(c)
			}
			if partial != nil && target.Defined() {
				plan = nil
			} else if plan != nil {
				target = c
				partial = nil
			} else {
				g.log.Info("gateway_fallback", "cid", c.String(), "result", "root_present")
				return
			}
		}
		mode := "root"
		if partial != nil && target.Defined() {
			mode = "leaf"
		} else if plan != nil {
			mode = "whole"
		}
		key := mode + ":" + target.String()
		if fallbackTried[key] {
			return
		}
		fallbackTried[key] = true
		delay = nil
		ch := make(chan []byte, 1)
		fallback = ch
		fallbackStarted = true
		if g.obs != nil {
			g.obs.fallbackTriggered.WithLabelValues("filebase").Inc()
		}
		go func() {
			t := time.Now()
			data, reason := g.fallback.readQueued(ctx, target, plan, 350*time.Millisecond)
			received := len(data)
			if data != nil && partial != nil {
				data = assembleLeafLimit(c, target, partial, data, g.limit)
				if data == nil {
					reason = "assembly_failed"
				}
			}
			if g.obs != nil {
				g.obs.fallbackResults.WithLabelValues("filebase", reason).Inc()
			}
			g.log.Info("gateway_fallback", "cid", c.String(), "result", reason, "leaf", partial != nil, "received", received, "start_ms", t.Sub(started).Milliseconds(), "elapsed_ms", time.Since(t).Milliseconds(), "bytes", len(data))
			ch <- data
		}()
	}
	maybeRecoveryHedge := func() {
		if fallback == nil && retried && !retrying {
			hedge()
		}
	}
	for {
		if native == nil && (peer == nil || retrying) && grace == nil {
			if delay != nil && ctx.Err() == nil {
				hedge()
			}
			if pinDelay != nil && ctx.Err() == nil {
				startPin()
			}
			if fallback == nil && pinResult == nil && retry == nil && !retrying {
				return
			}
		}
		select {
		case <-ctx.Done():
			if g.obs != nil {
				g.obs.deadline504.WithLabelValues(out.state, out.direct, strconv.FormatBool(fallbackStarted), strconv.FormatBool(pinStarted)).Inc()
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
				launch(false)
			}
		case <-grace:
			grace = nil
			launch(false)
		case <-peer:
			if directReady() {
				return
			}
			if !retried && strings.HasPrefix(out.state, "join_") && f != nil && f.err != nil {
				retry = f.done
			}
			maybeRecoveryHedge()
		case <-retry:
			retry = nil
			retried = true
			launch(false)
			retrying = f != nil
		case <-delay:
			// A warm task may have verified data while the writer drains.
			select {
			case <-peer:
				if directReady() {
					return
				}
			default:
			}
			hedge()
		case <-pinDelay:
			select {
			case <-peer:
				if directReady() {
					return
				}
			default:
			}
			startPin()
		case data := <-pinResult:
			pinResult = nil
			if data != nil && len(data) <= g.limit {
				if g.obs != nil {
					g.obs.fallbackWon.WithLabelValues("pinata").Inc()
				}
				out.gatewayReply = gatewayReply{data: data, status: 200}
				out.winner = "pinata"
				return
			}
		case data := <-fallback:
			fallback = nil
			if data != nil && len(data) <= g.limit {
				if g.obs != nil {
					g.obs.fallbackWon.WithLabelValues("filebase").Inc()
				}
				out.gatewayReply = gatewayReply{data: data, status: 200}
				out.winner = "filebase"
				return
			}
			maybeRecoveryHedge()
		}
	}
}

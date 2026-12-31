package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	chunker "github.com/ipfs/boxo/chunker"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	dagutils "github.com/ipfs/boxo/ipld/merkledag/dagutils"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	balanced "github.com/ipfs/boxo/ipld/unixfs/importer/balanced"
	imphelp "github.com/ipfs/boxo/ipld/unixfs/importer/helpers"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	ipld "github.com/ipfs/go-ipld-format"
	car "github.com/ipld/go-car/v2"
)

const defaultWarmFallbackGateways = "https://ipfs.filebase.io,https://gateway.pinata.cloud"

var errHTTPResponseSize = errors.New("response size")

// warmHTTPRace owns the operator-configured trustless HTTP candidates that used
// to live in fetchd. Upstream keys are symbolic, never caller-selected URLs.
type warmHTTPRace struct {
	enabled          bool
	client           *http.Client
	upstreams        map[string]string
	fallbacks        []string
	fallbackCarOnly  bool
	fallbackReaddCar bool
}

type warmHTTPCandidate struct {
	name, base, mode string
	carFallback      bool
}

// HTTPLaneTransfer counts response payload consumed by one trustless HTTP
// candidate. Payload bytes are counted after any transport decoding; they are
// for race duplication accounting, not exact wire-byte billing.
type HTTPLaneTransfer struct {
	Requests     int   `json:"requests"`
	PayloadBytes int64 `json:"payload_bytes"`
}

type httpTransferStats struct {
	mu    sync.Mutex
	lanes map[string]HTTPLaneTransfer
}

type httpTransferStatsContextKey struct{}

func newHTTPTransferStats() *httpTransferStats {
	return &httpTransferStats{lanes: map[string]HTTPLaneTransfer{}}
}

func withHTTPTransferStats(ctx context.Context, stats *httpTransferStats) context.Context {
	return context.WithValue(ctx, httpTransferStatsContextKey{}, stats)
}

func httpTransferStatsFrom(ctx context.Context) *httpTransferStats {
	stats, _ := ctx.Value(httpTransferStatsContextKey{}).(*httpTransferStats)
	return stats
}

func (s *httpTransferStats) request(lane string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	row := s.lanes[lane]
	row.Requests++
	s.lanes[lane] = row
	s.mu.Unlock()
}

func (s *httpTransferStats) add(lane string, bytes int) {
	if s == nil || bytes <= 0 {
		return
	}
	s.mu.Lock()
	row := s.lanes[lane]
	row.PayloadBytes += int64(bytes)
	s.lanes[lane] = row
	s.mu.Unlock()
}

func (s *httpTransferStats) Snapshot() map[string]HTTPLaneTransfer {
	out := map[string]HTTPLaneTransfer{}
	if s == nil {
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for lane, row := range s.lanes {
		out[lane] = row
	}
	return out
}

type countingReadCloser struct {
	io.ReadCloser
	add func(int)
}

func (r *countingReadCloser) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.add(n)
	}
	return n, err
}

type warmHTTPResult struct {
	blocks []blocks.Block
	lane   string
	err    error
}

func gatewayBase(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("gateway must be an http(s) base URL")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func warmHTTPRaceFromEnv() (*warmHTTPRace, error) {
	r := &warmHTTPRace{enabled: os.Getenv("ENGINE_WARM_HTTP_RACE") != "0", client: &http.Client{Transport: &http.Transport{MaxConnsPerHost: 8, IdleConnTimeout: 30 * time.Second}}}
	if !r.enabled {
		return r, nil
	}
	rawFallbacks, fallbackConfigured := os.LookupEnv("IPFS_FALLBACK_GATEWAYS")
	if !fallbackConfigured {
		rawFallbacks = defaultWarmFallbackGateways
	}
	seen := map[string]bool{}
	for _, raw := range strings.Split(rawFallbacks, ",") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		base, err := gatewayBase(raw)
		if err != nil {
			return nil, fmt.Errorf("IPFS_FALLBACK_GATEWAYS: %w", err)
		}
		if !seen[base] {
			seen[base] = true
			r.fallbacks = append(r.fallbacks, base)
		}
	}
	if len(r.fallbacks) > 4 {
		return nil, errors.New("IPFS_FALLBACK_GATEWAYS accepts at most 4 gateways")
	}
	r.upstreams = map[string]string{}
	for _, item := range []struct{ key, env, fallback string }{
		{"pump", "ENGINE_PUMP_GATEWAY", "https://pump.mypinata.cloud"},
		{"flap", "ENGINE_FLAP_GATEWAY", "https://flap.mypinata.cloud"},
	} {
		raw, configured := os.LookupEnv(item.env)
		if !configured {
			raw = item.fallback
		}
		if strings.TrimSpace(raw) == "" {
			continue
		}
		base, err := gatewayBase(raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", item.env, err)
		}
		r.upstreams[item.key] = base
	}
	return r, nil
}

// carOnlyFallback returns a copy whose public fallback DAG path keeps the
// original trustless CAR representation instead of plain-response reimport.
func (r *warmHTTPRace) carOnlyFallback() *warmHTTPRace {
	if r == nil {
		return nil
	}
	limited := *r
	limited.fallbackCarOnly = true
	limited.fallbackReaddCar = false
	return &limited
}

// readdCarFallback returns a copy whose public fallback DAG path races the
// plain-response local reimport with trustless CAR. This is appropriate for
// small single-block metadata: the duplicate payload is tiny, while the two
// gateway paths have mostly independent cold-tail behavior.
func (r *warmHTTPRace) readdCarFallback() *warmHTTPRace {
	if r == nil {
		return nil
	}
	limited := *r
	limited.fallbackCarOnly = false
	limited.fallbackReaddCar = true
	return &limited
}

func (r *warmHTTPRace) candidates(root cid.Cid, upstream string, allUpstreams bool) []warmHTTPCandidate {
	var out []warmHTTPCandidate
	seen := map[[2]string]int{}
	add := func(name, base, mode string, carFallback bool) {
		key := [2]string{base, mode}
		if base == "" {
			return
		}
		if index, ok := seen[key]; ok {
			out[index].carFallback = out[index].carFallback || carFallback
			return
		}
		seen[key] = len(out)
		out = append(out, warmHTTPCandidate{name: name, base: base, mode: mode, carFallback: carFallback})
	}
	upstreamKeys := []string{upstream}
	if allUpstreams {
		upstreamKeys = []string{"pump", "flap"}
	}
	for _, key := range upstreamKeys {
		base := r.upstreams[key]
		if base == "" {
			continue
		}
		mode := "car"
		if root.Type() == cid.Raw {
			mode = "raw"
		} else {
			mode = "readd"
		}
		name := "upstream"
		if allUpstreams {
			name += "-" + key
		}
		add(name, base, mode, false)
	}
	for i, base := range r.fallbacks {
		if root.Type() == cid.Raw {
			add(fmt.Sprintf("fallback-%d", i), base, "raw", false)
			continue
		}
		name := fmt.Sprintf("fallback-%d", i)
		if r.fallbackReaddCar {
			add(name, base, "readd", false)
			add(name, base, "car", false)
			continue
		}
		mode := "readd"
		if r.fallbackCarOnly {
			mode = "car"
		}
		add(name, base, mode, true)
	}
	return out
}

func (r *warmHTTPRace) fetch(ctx context.Context, root cid.Cid, limit int, upstream string, allUpstreams bool, publish ...func(blocks.Block) error) ([]blocks.Block, string, error) {
	plain := firstBlockPublisher(publish)
	return r.fetchTagged(ctx, root, limit, upstream, allUpstreams, func(_ string, b blocks.Block) error {
		if plain == nil {
			return nil
		}
		return plain(b)
	})
}

func (r *warmHTTPRace) fetchTagged(ctx context.Context, root cid.Cid, limit int, upstream string, allUpstreams bool, publish func(string, blocks.Block) error) ([]blocks.Block, string, error) {
	candidates := r.candidates(root, upstream, allUpstreams)
	if len(candidates) == 0 {
		return nil, "", errors.New("no_trustless_source")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan warmHTTPResult, len(candidates))
	for _, candidate := range candidates {
		candidate := candidate
		go func() {
			answers <- r.fetchCandidate(ctx, candidate, root, limit, publish)
		}()
	}
	errs := make([]error, 0, len(candidates))
	for range candidates {
		result := <-answers
		if result.err == nil {
			cancel()
			return result.blocks, result.lane, nil
		}
		errs = append(errs, errors.New(result.lane+": "+result.err.Error()))
	}
	return nil, "", errors.Join(errs...)
}

func firstBlockPublisher(publish []func(blocks.Block) error) func(blocks.Block) error {
	if len(publish) == 0 {
		return nil
	}
	return publish[0]
}

func (r *warmHTTPRace) fetchCandidate(ctx context.Context, candidate warmHTTPCandidate, root cid.Cid, limit int, publish func(string, blocks.Block) error) warmHTTPResult {
	result := warmHTTPResult{lane: candidate.name + "-" + candidate.mode}
	finish := func(out warmHTTPResult) warmHTTPResult {
		if candidate.mode == "readd" {
			return r.readdFallbackCar(ctx, candidate, root, limit, publish, out)
		}
		return out
	}
	emit := func(b blocks.Block) error {
		if publish == nil {
			return nil
		}
		return publish(result.lane, b)
	}
	path := candidate.base + "/ipfs/" + root.String()
	maxRead := limit + 1
	if candidate.mode == "car" {
		path += "?format=car&dag-scope=all"
		maxRead = limit + 262144 + 1
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		result.err = err
		return finish(result)
	}
	if candidate.mode == "car" {
		req.Header.Set("Accept", "application/vnd.ipld.car")
	}
	req.Header.Set("User-Agent", "ipfs-accelerator/0.4")
	stats := httpTransferStatsFrom(ctx)
	if stats != nil {
		stats.request(result.lane)
	}
	res, err := r.client.Do(req)
	if err != nil {
		result.err = err
		return finish(result)
	}
	if stats != nil {
		res.Body = &countingReadCloser{ReadCloser: res.Body, add: func(n int) { stats.add(result.lane, n) }}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
		result.err = fmt.Errorf("gateway status %d", res.StatusCode)
		return finish(result)
	}
	if candidate.mode == "car" {
		result.blocks, result.err = streamCarBlocks(res.Body, root, limit, emit)
		return finish(result)
	}
	if candidate.mode == "readd" {
		result.blocks, result.err = r.streamReaddAndLoad(ctx, res.Body, root, limit, emit)
		return finish(result)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, int64(maxRead)))
	if err != nil {
		result.err = err
		return finish(result)
	}
	if len(body) >= maxRead {
		result.err = errHTTPResponseSize
		return finish(result)
	}
	switch candidate.mode {
	case "raw":
		var got cid.Cid
		got, err = root.Prefix().Sum(body)
		if err == nil && !got.Equals(root) {
			err = errors.New("hash mismatch")
		}
		if err == nil {
			var b blocks.Block
			b, err = blocks.NewBlockWithCid(body, root)
			if err == nil {
				result.blocks = []blocks.Block{b}
			}
		}
	case "car":
		result.blocks, err = orderedLimit(job{CID: root.String(), Car: body}, limit)
	case "readd":
		result.blocks, err = r.readdAndLoad(ctx, root, body, limit)
	default:
		err = errors.New("unknown candidate")
	}
	result.err = err
	return finish(result)
}

// readdFallbackCar keeps the general CAR path as a sequential correctness
// fallback instead of a concurrent duplicate request. Standard launchpad
// layouts—the common case—pay for only one fallback representation; a layout
// the local importer cannot reproduce, a bad plain response, or a plain-only
// gateway error can still be recovered by the trustless CAR endpoint.
func (r *warmHTTPRace) readdFallbackCar(ctx context.Context, candidate warmHTTPCandidate, root cid.Cid, limit int, publish func(string, blocks.Block) error, result warmHTTPResult) warmHTTPResult {
	if result.err == nil || errors.Is(result.err, errHTTPResponseSize) || ctx.Err() != nil || !candidate.carFallback {
		return result
	}
	carCandidate := candidate
	carCandidate.mode = "car"
	carResult := r.fetchCandidate(ctx, carCandidate, root, limit, publish)
	if carResult.err == nil {
		return carResult
	}
	result.err = errors.Join(result.err, carResult.err)
	return result
}

// importUnixFSBlocks locally applies the same balanced UnixFS layout Kubo uses
// for single-file add. Building the DAG in memory avoids two multipart add
// round trips plus one block/get per node on the warm HTTP winner path; the
// normal verified writeback remains the single authoritative write.

const unixfsImportWorkers = 8

type unixfsLeafResult struct {
	node ipld.Node
	err  error
	size int
}

type rawLeafJob struct {
	index int
	data  []byte
}

// unixfsLeafStream starts leaf construction as soon as each deterministic
// 256KiB chunk completes. The final chunk is held until another byte or EOF
// proves the input is multi-chunk, so single-chunk inline files are never
// speculatively published. Chunks are copied so retained blocks never pin the
// separately buffered response body.
type unixfsLeafStream struct {
	prefix    cid.Prefix
	chunkSize int
	jobs      chan rawLeafJob
	wg        sync.WaitGroup
	resultMu  sync.Mutex
	results   map[int]unixfsLeafResult
	publish   func(blocks.Block) error
	pending   []byte
	chunks    int
}

func newUnixfsLeafStream(prefix cid.Prefix, rawLeaves bool, publish func(blocks.Block) error) *unixfsLeafStream {
	s := &unixfsLeafStream{
		prefix:    prefix,
		chunkSize: int(chunker.DefaultBlockSize),
		jobs:      make(chan rawLeafJob, 64),
		results:   map[int]unixfsLeafResult{},
		publish:   publish,
	}
	makeLeaf := func(data []byte) (ipld.Node, error) {
		if rawLeaves {
			return dag.NewRawNodeWPrefix(data, s.prefix)
		}
		return unixFSFileLeaf(data, s.prefix)
	}
	workers := unixfsImportWorkers
	for range workers {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			for job := range s.jobs {
				node, err := makeLeaf(job.data)
				if err == nil {
					node.Cid()
					node.RawData()
					if s.publish != nil {
						var b blocks.Block
						b, err = blocks.NewBlockWithCid(node.RawData(), node.Cid())
						if err == nil {
							err = s.publish(b)
						}
					}
				}
				s.resultMu.Lock()
				s.results[job.index] = unixfsLeafResult{node: node, err: err, size: len(job.data)}
				s.resultMu.Unlock()
			}
		}()
	}
	return s
}

func (s *unixfsLeafStream) write(p []byte) {
	s.pending = append(s.pending, p...)
	for len(s.pending) > s.chunkSize || (len(s.pending) == s.chunkSize && s.chunks != 0) {
		chunk := append([]byte(nil), s.pending[:s.chunkSize]...)
		s.pending = append([]byte(nil), s.pending[s.chunkSize:]...)
		s.jobs <- rawLeafJob{index: s.chunks, data: chunk}
		s.chunks++
	}
}

func (s *unixfsLeafStream) finish() []unixfsLeafResult {
	if len(s.pending) != 0 && s.chunks != 0 {
		chunk := append([]byte(nil), s.pending...)
		s.pending = nil
		s.jobs <- rawLeafJob{index: s.chunks, data: chunk}
		s.chunks++
	}
	close(s.jobs)
	s.wg.Wait()
	s.resultMu.Lock()
	defer s.resultMu.Unlock()
	leaves := make([]unixfsLeafResult, s.chunks)
	for index, leaf := range s.results {
		leaves[index] = leaf
	}
	return leaves
}

func (s *unixfsLeafStream) discard() {
	s.pending = nil
	close(s.jobs)
	s.wg.Wait()
}

func assembleStreamedUnixFS(total int, leaves []unixfsLeafResult, prefix cid.Prefix) (cid.Cid, map[cid.Cid]blocks.Block, bool, error) {
	chunkSize := int(chunker.DefaultBlockSize)
	if total <= chunkSize || len(leaves) != (total+chunkSize-1)/chunkSize || len(leaves) > imphelp.DefaultLinksPerBlock {
		return cid.Undef, nil, false, nil
	}
	root := dag.NodeWithData(nil)
	if err := root.SetCidBuilder(prefix); err != nil {
		return cid.Undef, nil, true, err
	}
	fs := unixfs.NewFSNode(unixfs.TFile)
	found := map[cid.Cid]blocks.Block{}
	sum := 0
	for _, leaf := range leaves {
		if leaf.err != nil {
			return cid.Undef, nil, true, leaf.err
		}
		if err := root.AddNodeLink("", leaf.node); err != nil {
			return cid.Undef, nil, true, err
		}
		size := leaf.size
		if size == 0 {
			size = len(leaf.node.RawData())
		}
		sum += size
		fs.AddBlockSize(uint64(size))
		b, err := blocks.NewBlockWithCid(leaf.node.RawData(), leaf.node.Cid())
		if err != nil {
			return cid.Undef, nil, true, err
		}
		found[leaf.node.Cid()] = b
	}
	if sum != total {
		return cid.Undef, nil, true, errors.New("streamed chunk size")
	}
	fsData, err := fs.GetBytes()
	if err != nil {
		return cid.Undef, nil, true, err
	}
	root.SetData(fsData)
	root.Cid()
	rootBlock, err := blocks.NewBlockWithCid(root.RawData(), root.Cid())
	if err != nil {
		return cid.Undef, nil, true, err
	}
	found[root.Cid()] = rootBlock
	return root.Cid(), found, true, nil
}

// streamCarBlocks validates and publishes a root-first CAR as blocks arrive.
// A child is published only after a hash-verified parent chain from the exact
// root proves DAG membership; out-of-order blocks are buffered until their
// parent arrives. Final DAG validation still decides whether the lane is
// complete, while the already published prefix remains useful to competing
// transports.
func streamCarBlocks(reader io.Reader, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, error) {
	br, err := car.NewBlockReader(reader, car.MaxAllowedSectionSize(uint64(limit+4096)))
	if err != nil {
		return nil, err
	}
	if br.Version != 1 || len(br.Roots) != 1 || !root.Equals(br.Roots[0]) {
		return nil, errors.New("unexpected root or version")
	}
	found := map[cid.Cid]blocks.Block{}
	members := map[cid.Cid]bool{root: true}
	total := 0
	var pending []blocks.Block
	emit := func(b blocks.Block) error {
		if publish != nil {
			return publish(b)
		}
		return nil
	}
	activate := func(b blocks.Block) (bool, error) {
		if !members[b.Cid()] {
			return false, nil
		}
		if b.Cid().Type() == cid.DagProtobuf {
			nd, err := dag.DecodeProtobuf(b.RawData())
			if err != nil {
				return false, err
			}
			fs, err := unixfs.FSNodeFromBytes(nd.Data())
			if err != nil || (fs.Type() != unixfs.TFile && fs.Type() != unixfs.TRaw) || fs.FileSize() > uint64(limit) {
				return false, errors.New("unsupported file")
			}
			if len(nd.Links()) > 64 {
				return false, errors.New("too many links")
			}
			for _, link := range nd.Links() {
				members[link.Cid] = true
			}
		}
		if err := emit(b); err != nil {
			return false, err
		}
		return true, nil
	}
	note := func(b blocks.Block) error {
		active, err := activate(b)
		if err != nil {
			return err
		}
		if !active {
			pending = append(pending, b)
			return nil
		}
		for progress := true; progress && len(pending) > 0; {
			progress = false
			rest := pending[:0]
			for _, child := range pending {
				active, err := activate(child)
				if err != nil {
					return err
				}
				if active {
					progress = true
				} else {
					rest = append(rest, child)
				}
			}
			pending = rest
		}
		return nil
	}
	for {
		b, err := br.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		c := b.Cid()
		p := c.Prefix()
		total += len(b.RawData())
		if found[c] != nil || len(found) >= 64 || total > limit+65536 || p.MhType != 0x12 || p.MhLength != 32 || (c.Type() != cid.Raw && c.Type() != cid.DagProtobuf) {
			return nil, errors.New("invalid block set")
		}
		found[c] = b
		if err := note(b); err != nil {
			return nil, err
		}
	}
	if len(pending) != 0 {
		return nil, errors.New("unrelated block")
	}
	return validateLimit(root, found, limit)
}

// importFlatUnixFSBlocks is the exact depth-1 balanced layout used for every
// file small enough to fit this pipeline's 64-block validation bound. Leaf
// hashing/encoding is CPU-bound and independent, so compute chunks in parallel
// while preserving chunk order in the root links. Larger or empty inputs use
// the generic boxo importer below as the reference implementation.
func importFlatUnixFSBlocks(body []byte, prefix cid.Prefix, rawLeaves bool) (cid.Cid, map[cid.Cid]blocks.Block, bool, error) {
	chunkSize := int(chunker.DefaultBlockSize)
	if len(body) <= chunkSize {
		return cid.Undef, nil, false, nil
	}
	chunks := (len(body) + chunkSize - 1) / chunkSize
	if chunks == 1 || chunks > imphelp.DefaultLinksPerBlock {
		return cid.Undef, nil, false, nil
	}
	type leafResult struct {
		node ipld.Node
		err  error
	}
	leaves := make([]leafResult, chunks)
	workers := min(unixfsImportWorkers, chunks)
	jobs := make(chan int, chunks)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				start := index * chunkSize
				end := min(start+chunkSize, len(body))
				data := body[start:end]
				var node ipld.Node
				var err error
				if rawLeaves {
					node, err = dag.NewRawNodeWPrefix(data, prefix)
				} else {
					node, err = unixFSFileLeaf(data, prefix)
				}
				if err == nil {
					// Encode and hash non-raw leaves inside the worker. Otherwise their
					// protobuf encoding would be deferred back to the serial root pass.
					node.Cid()
					node.RawData()
				}
				leaves[index] = leafResult{node: node, err: err}
			}
		}()
	}
	for index := range chunks {
		jobs <- index
	}
	close(jobs)
	wg.Wait()
	root := dag.NodeWithData(nil)
	if err := root.SetCidBuilder(prefix); err != nil {
		return cid.Undef, nil, true, err
	}
	// Raw leaf blocks normally share the large body backing array. That is
	// memory-neutral when every leaf is distinct because the cache retains all
	// chunks and accounts their full length. Once identical chunks collapse in
	// the found map, however, retaining only a subslice can keep the complete
	// body alive while charging only the deduplicated bytes. Copy all leaves in
	// that rare case so copycat memory stays within its accounted budget.
	if rawLeaves {
		seen := map[cid.Cid]bool{}
		duplicated := false
		for _, leaf := range leaves {
			if leaf.err == nil {
				if seen[leaf.node.Cid()] {
					duplicated = true
					break
				}
				seen[leaf.node.Cid()] = true
			}
		}
		if duplicated {
			for index, leaf := range leaves {
				if leaf.err != nil {
					continue
				}
				data := append([]byte(nil), leaf.node.RawData()...)
				b, err := blocks.NewBlockWithCid(data, leaf.node.Cid())
				if err != nil {
					return cid.Undef, nil, true, err
				}
				node, err := dag.DecodeRawBlock(b)
				if err != nil {
					return cid.Undef, nil, true, err
				}
				leaves[index].node = node
			}
		}
	}
	fs := unixfs.NewFSNode(unixfs.TFile)
	found := map[cid.Cid]blocks.Block{}
	for index, leaf := range leaves {
		if leaf.err != nil {
			return cid.Undef, nil, true, leaf.err
		}
		start := index * chunkSize
		end := min(start+chunkSize, len(body))
		if err := root.AddNodeLink("", leaf.node); err != nil {
			return cid.Undef, nil, true, err
		}
		fs.AddBlockSize(uint64(end - start))
		b, err := blocks.NewBlockWithCid(leaf.node.RawData(), leaf.node.Cid())
		if err != nil {
			return cid.Undef, nil, true, err
		}
		found[leaf.node.Cid()] = b
	}
	fsData, err := fs.GetBytes()
	if err != nil {
		return cid.Undef, nil, true, err
	}
	root.SetData(fsData)
	root.Cid()
	rootBlock, err := blocks.NewBlockWithCid(root.RawData(), root.Cid())
	if err != nil {
		return cid.Undef, nil, true, err
	}
	found[root.Cid()] = rootBlock
	return root.Cid(), found, true, nil
}

func unixFSFileLeaf(data []byte, prefix cid.Prefix) (ipld.Node, error) {
	fs := unixfs.NewFSNode(unixfs.TFile)
	fs.SetData(data)
	encoded, err := fs.GetBytes()
	if err != nil {
		return nil, err
	}
	node := dag.NodeWithData(encoded)
	if err := node.SetCidBuilder(prefix); err != nil {
		return nil, err
	}
	return node, nil
}

func importUnixFSBlocks(body []byte, version int, rawLeaves bool) (cid.Cid, map[cid.Cid]blocks.Block, error) {
	prefix, err := dag.PrefixForCidVersion(version)
	if err != nil {
		return cid.Undef, nil, err
	}
	if root, found, ok, err := importFlatUnixFSBlocks(body, prefix, rawLeaves); ok || err != nil {
		return root, found, err
	}
	ds := dagutils.NewMemoryDagService()
	params := imphelp.DagBuilderParams{
		Dagserv:    ds,
		Maxlinks:   imphelp.DefaultLinksPerBlock,
		RawLeaves:  rawLeaves,
		CidBuilder: prefix,
	}
	builder, err := params.New(chunker.NewSizeSplitter(bytes.NewReader(body), chunker.DefaultBlockSize))
	if err != nil {
		return cid.Undef, nil, err
	}
	rootNode, err := balanced.Layout(builder)
	if err != nil {
		return cid.Undef, nil, err
	}
	found := map[cid.Cid]blocks.Block{}
	seen := map[cid.Cid]bool{}
	ctx := context.Background()
	var walk func(ipld.Node, int) error
	walk = func(node ipld.Node, depth int) error {
		if depth > 8 || seen[node.Cid()] {
			if depth > 8 {
				return errors.New("imported DAG depth")
			}
			return nil
		}
		seen[node.Cid()] = true
		if len(found) >= 64 {
			return errors.New("imported DAG size")
		}
		b, err := blocks.NewBlockWithCid(node.RawData(), node.Cid())
		if err != nil {
			return err
		}
		found[node.Cid()] = b
		for _, link := range node.Links() {
			child, err := ds.Get(ctx, link.Cid)
			if err != nil {
				return err
			}
			if err := walk(child, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(rootNode, 0); err != nil {
		return cid.Undef, nil, err
	}
	return rootNode.Cid(), found, nil
}

// streamReaddAndLoad overlaps leaf hashing and speculative writeback with
// the response download for the common depth-1 UnixFS layouts. CIDv1 uses the
// dominant raw-leaf layout; CIDv0 uses legacy dag-pb leaves. Leaf blocks are
// individually hash-verified before publication, but their target-DAG membership
// is proven only when the final root is assembled; a mismatch can therefore
// leave valid but unrelated leaf blocks in Kubo. The full body remains buffered
// so a mismatched input still uses the exact generic importer fallback before
// validation.
func (r *warmHTTPRace) streamReaddAndLoad(ctx context.Context, reader io.Reader, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, error) {
	prefix, err := dag.PrefixForCidVersion(int(root.Version()))
	if err != nil {
		return nil, err
	}
	stream := newUnixfsLeafStream(prefix, root.Version() == 1, publish)
	finished := false
	finish := func(flush bool) []unixfsLeafResult {
		if finished {
			return nil
		}
		finished = true
		if !flush {
			stream.discard()
			return nil
		}
		return stream.finish()
	}
	maxRead := limit + 1
	body := bytes.NewBuffer(make([]byte, 0, min(maxRead, 8<<20)))
	buf := make([]byte, 64<<10)
	for {
		n, readErr := reader.Read(buf)
		if n > 0 {
			body.Write(buf[:n])
			if body.Len() >= maxRead {
				finish(false)
				return nil, errHTTPResponseSize
			}
			stream.write(buf[:n])
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			finish(false)
			return nil, readErr
		}
	}
	leaves := finish(true)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	got, found, ok, err := assembleStreamedUnixFS(body.Len(), leaves, prefix)
	if err != nil {
		return nil, err
	}
	if ok && got.Equals(root) {
		return validateLimit(root, found, limit)
	}
	return r.readdAndLoad(ctx, root, body.Bytes(), limit)
}

func (r *warmHTTPRace) readdAndLoad(ctx context.Context, root cid.Cid, body []byte, limit int) ([]blocks.Block, error) {
	type addCombo struct {
		version   int
		rawLeaves bool
	}
	combos := []addCombo{{1, true}, {1, false}}
	if root.Version() == 0 {
		combos = []addCombo{{0, false}}
	}
	for _, combo := range combos {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		got, found, err := importUnixFSBlocks(body, combo.version, combo.rawLeaves)
		if err != nil {
			return nil, err
		}
		if got.Equals(root) {
			return validateLimit(root, found, limit)
		}
	}
	return nil, errors.New("readd_mismatch")
}

// fetchKubo retrieves through the colocated Kubo API. Offline mode races the
// already-written local repository; online mode additionally lets Kubo use its
// own Bitswap/provider discovery as an independent network lane. raw roots are
// exact block reads; dag-pb files use a cat byte stream plus the same
// deterministic UnixFS reconstruction as plain gateway responses. A layout the
// standard importer cannot reproduce is simply a miss and leaves the other
// lanes running.
func fetchKubo(ctx context.Context, cl *http.Client, base string, root cid.Cid, limit int, publish func(blocks.Block) error, offline bool) ([]blocks.Block, string, error) {
	if cl == nil || base == "" {
		return nil, "", errors.New("local Kubo unavailable")
	}
	lane := "kubo-network"
	query := url.Values{"arg": {root.String()}}
	if offline {
		lane = "kubo-local"
		query.Set("offline", "true")
	}
	stats := httpTransferStatsFrom(ctx)
	if stats != nil {
		stats.request(lane)
	}
	if root.Type() == cid.Raw {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v0/block/get?"+query.Encode(), nil)
		if err != nil {
			return nil, "", err
		}
		res, err := cl.Do(req)
		if err != nil {
			return nil, "", err
		}
		if stats != nil {
			res.Body = &countingReadCloser{ReadCloser: res.Body, add: func(n int) { stats.add(lane, n) }}
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
			return nil, "", fmt.Errorf("local status %d", res.StatusCode)
		}
		body, err := io.ReadAll(io.LimitReader(res.Body, int64(limit+1)))
		if err != nil {
			return nil, "", err
		}
		if len(body) >= limit+1 {
			return nil, "", errHTTPResponseSize
		}
		got, err := root.Prefix().Sum(body)
		if err != nil || !got.Equals(root) {
			return nil, "", errors.New("local hash mismatch")
		}
		b, err := blocks.NewBlockWithCid(body, root)
		if err != nil {
			return nil, "", err
		}
		if publish != nil {
			if err := publish(b); err != nil {
				return nil, "", err
			}
		}
		return []blocks.Block{b}, lane, nil
	}
	query.Set("length", strconv.Itoa(limit+1))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v0/cat?"+query.Encode(), nil)
	if err != nil {
		return nil, "", err
	}
	res, err := cl.Do(req)
	if err != nil {
		return nil, "", err
	}
	if stats != nil {
		res.Body = &countingReadCloser{ReadCloser: res.Body, add: func(n int) { stats.add(lane, n) }}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
		return nil, "", fmt.Errorf("local status %d", res.StatusCode)
	}
	readder := &warmHTTPRace{}
	bs, err := readder.streamReaddAndLoad(ctx, res.Body, root, limit, publish)
	if err != nil {
		return nil, "", err
	}
	return bs, lane, nil
}

func fetchLocalKubo(ctx context.Context, cl *http.Client, base string, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	return fetchKubo(ctx, cl, base, root, limit, publish, true)
}

func fetchNetworkKubo(ctx context.Context, cl *http.Client, base string, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	return fetchKubo(ctx, cl, base, root, limit, publish, false)
}

type transportOutcome struct {
	blocks []blocks.Block
	peer   string
	err    error
}

type bitswapFetch func(context.Context, func(blocks.Block) error) ([]blocks.Block, string, error)

// unionHarvest validates blocks as either transport publishes them. CAR and
// Bitswap often cover complementary prefixes while they race; waiting for one
// complete lane discards that overlap. Callers may only note blocks whose hash
// the transport has already verified. Membership is proven from the verified
// root before a child joins the union, so speculative readd leaves from a
// non-matching HTTP body cannot poison validation.
type unionHarvest struct {
	root         cid.Cid
	limit        int
	mu           sync.Mutex
	members      map[cid.Cid]bool
	pending      []unionPendingBlock
	found        map[cid.Cid]blocks.Block
	expected     int
	contributors map[string]bool
	ordered      []blocks.Block
	complete     bool
	done         chan struct{}
}

type unionPendingBlock struct {
	source string
	block  blocks.Block
}

func newUnionHarvest(root cid.Cid, limit int) *unionHarvest {
	return &unionHarvest{
		root:         root,
		limit:        limit,
		members:      map[cid.Cid]bool{root: true},
		found:        map[cid.Cid]blocks.Block{},
		expected:     1,
		contributors: map[string]bool{},
		done:         make(chan struct{}),
	}
}

func (u *unionHarvest) activateLocked(item unionPendingBlock) (bool, error) {
	c := item.block.Cid()
	if !u.members[c] {
		return false, nil
	}
	if c.Type() == cid.DagProtobuf {
		nd, err := dag.DecodeProtobuf(item.block.RawData())
		if err != nil {
			return false, err
		}
		fs, err := unixfs.FSNodeFromBytes(nd.Data())
		if err != nil || (fs.Type() != unixfs.TFile && fs.Type() != unixfs.TRaw) || fs.FileSize() > uint64(u.limit) || len(nd.Links()) > 64 {
			return false, errors.New("unsupported file")
		}
		for _, link := range nd.Links() {
			if !u.members[link.Cid] {
				u.members[link.Cid] = true
				u.expected++
			}
		}
	}
	u.found[c] = item.block
	u.contributors[item.source] = true
	return true, nil
}

func (u *unionHarvest) note(source string, b blocks.Block) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.complete {
		return
	}
	active, err := u.activateLocked(unionPendingBlock{source: source, block: b})
	if err != nil {
		return
	}
	if !active {
		u.pending = append(u.pending, unionPendingBlock{source: source, block: b})
		return
	}
	for progress := true; progress && len(u.pending) > 0; {
		progress = false
		rest := u.pending[:0]
		for _, item := range u.pending {
			active, err := u.activateLocked(item)
			if err != nil {
				continue
			}
			if active {
				progress = true
			} else {
				rest = append(rest, item)
			}
		}
		u.pending = rest
	}
	if len(u.found) != u.expected || u.expected == 1 {
		return
	}
	ordered, err := validateLimit(u.root, u.found, u.limit)
	if err != nil {
		return
	}
	u.ordered = ordered
	u.complete = true
	close(u.done)
}

func (u *unionHarvest) result() ([]blocks.Block, string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	var parts []string
	if u.contributors["bitswap"] {
		parts = append(parts, "bitswap")
	}
	var httpLanes []string
	for name := range u.contributors {
		if name != "bitswap" {
			httpLanes = append(httpLanes, name)
		}
	}
	sort.Strings(httpLanes)
	parts = append(parts, httpLanes...)
	return u.ordered, "union:" + strings.Join(parts, "+")
}

// raceTransports starts configured trustless HTTP lanes beside Bitswap. Both
// sides publish through one deduplicated writer. Multi-block DAGs also enter a
// membership-checked union, so complementary verified blocks from the loser
// still shorten the critical path instead of only becoming writeback overlap.
func raceTransports(ctx context.Context, tr *warmHTTPRace, upstream string, allUpstreams bool, root cid.Cid, limit int, bit bitswapFetch, publish func(blocks.Block) error, local ...bitswapFetch) ([]blocks.Block, string, error) {
	raceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var union *unionHarvest
	var unionDone <-chan struct{}
	if root.Type() == cid.DagProtobuf {
		union = newUnionHarvest(root, limit)
		unionDone = union.done
	}
	var mu sync.Mutex
	published := map[cid.Cid]bool{}
	publishOnce := func(source string, b blocks.Block) error {
		mu.Lock()
		if published[b.Cid()] {
			mu.Unlock()
			return nil
		}
		published[b.Cid()] = true
		mu.Unlock()
		if err := publish(b); err != nil {
			return err
		}
		if union != nil {
			union.note(source, b)
		}
		return nil
	}
	lanes := 1 + len(local)
	httpLane := tr != nil && tr.enabled && len(tr.candidates(root, upstream, allUpstreams)) > 0
	if httpLane {
		lanes++
	}
	answers := make(chan transportOutcome, lanes)
	go func() {
		bs, peer, err := bit(raceCtx, func(b blocks.Block) error { return publishOnce("bitswap", b) })
		answers <- transportOutcome{blocks: bs, peer: peer, err: err}
	}()
	for _, extraLane := range local {
		extraLane := extraLane
		go func() {
			bs, peer, err := extraLane(raceCtx, func(b blocks.Block) error { return publishOnce("local", b) })
			answers <- transportOutcome{blocks: bs, peer: peer, err: err}
		}()
	}
	if httpLane {
		go func() {
			bs, lane, err := tr.fetchTagged(raceCtx, root, limit, upstream, allUpstreams, func(source string, b blocks.Block) error { return publishOnce(source, b) })
			if err == nil {
				for _, b := range bs {
					if err = publishOnce(lane, b); err != nil {
						break
					}
				}
			}
			answers <- transportOutcome{blocks: bs, peer: "http:" + lane, err: err}
		}()
	}
	errs := make([]error, 0, lanes)
	for finished := 0; finished < lanes; {
		select {
		case outcome := <-answers:
			finished++
			if outcome.err == nil {
				cancel()
				return outcome.blocks, outcome.peer, nil
			}
			errs = append(errs, outcome.err)
		case <-unionDone:
			cancel()
			blocks, peer := union.result()
			return blocks, peer, nil
		}
	}
	return nil, "", errors.Join(errs...)
}

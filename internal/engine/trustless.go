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
)

const defaultWarmFallbackGateways = "https://ipfs.filebase.io,https://gateway.pinata.cloud"

// warmHTTPRace owns the operator-configured trustless HTTP candidates that used
// to live in fetchd. Upstream keys are symbolic, never caller-selected URLs.
type warmHTTPRace struct {
	enabled   bool
	client    *http.Client
	upstreams map[string]string
	fallbacks []string
}

type warmHTTPCandidate struct {
	name, base, mode string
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

func (r *warmHTTPRace) candidates(root cid.Cid, upstream string) []warmHTTPCandidate {
	var out []warmHTTPCandidate
	seen := map[string]bool{}
	add := func(name, base, mode string) {
		if base == "" || seen[base] {
			return
		}
		seen[base] = true
		out = append(out, warmHTTPCandidate{name: name, base: base, mode: mode})
	}
	if base := r.upstreams[upstream]; base != "" {
		mode := "car"
		if root.Type() == cid.Raw {
			mode = "raw"
		} else {
			mode = "readd"
		}
		add("upstream", base, mode)
	}
	for i, base := range r.fallbacks {
		mode := "car"
		if root.Type() == cid.Raw {
			mode = "raw"
		}
		add(fmt.Sprintf("fallback-%d", i), base, mode)
	}
	return out
}

func (r *warmHTTPRace) fetch(ctx context.Context, root cid.Cid, limit int, upstream string) ([]blocks.Block, string, error) {
	candidates := r.candidates(root, upstream)
	if len(candidates) == 0 {
		return nil, "", errors.New("no_trustless_source")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan warmHTTPResult, len(candidates))
	for _, candidate := range candidates {
		candidate := candidate
		go func() { answers <- r.fetchCandidate(ctx, candidate, root, limit) }()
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

func (r *warmHTTPRace) fetchCandidate(ctx context.Context, candidate warmHTTPCandidate, root cid.Cid, limit int) warmHTTPResult {
	result := warmHTTPResult{lane: candidate.name + "-" + candidate.mode}
	path := candidate.base + "/ipfs/" + root.String()
	maxRead := limit + 1
	if candidate.mode == "car" {
		path += "?format=car&dag-scope=all"
		maxRead = limit + 262144 + 1
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		result.err = err
		return result
	}
	if candidate.mode == "car" {
		req.Header.Set("Accept", "application/vnd.ipld.car")
	}
	req.Header.Set("User-Agent", "ipfs-accelerator/0.4")
	res, err := r.client.Do(req)
	if err != nil {
		result.err = err
		return result
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
		result.err = fmt.Errorf("gateway status %d", res.StatusCode)
		return result
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, int64(maxRead)))
	if err != nil {
		result.err = err
		return result
	}
	if len(body) >= maxRead {
		result.err = errors.New("response size")
		return result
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
	return result
}

// importUnixFSBlocks locally applies the same balanced UnixFS layout Kubo uses
// for single-file add. Building the DAG in memory avoids two multipart add
// round trips plus one block/get per node on the warm HTTP winner path; the
// normal verified writeback remains the single authoritative write.

const unixfsImportWorkers = 8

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

type transportOutcome struct {
	blocks []blocks.Block
	peer   string
	err    error
}

type bitswapFetch func(context.Context, func(blocks.Block) error) ([]blocks.Block, string, error)

// raceTransports starts configured trustless HTTP lanes beside Bitswap. Both
// sides publish through one deduplicated writer; partial verified Bitswap
// blocks already written remain useful even when a complete HTTP DAG wins.
func raceTransports(ctx context.Context, tr *warmHTTPRace, upstream string, root cid.Cid, limit int, bit bitswapFetch, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	raceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	published := map[cid.Cid]bool{}
	publishOnce := func(b blocks.Block) error {
		mu.Lock()
		if published[b.Cid()] {
			mu.Unlock()
			return nil
		}
		published[b.Cid()] = true
		mu.Unlock()
		return publish(b)
	}
	lanes := 1
	if tr != nil && tr.enabled && len(tr.candidates(root, upstream)) > 0 {
		lanes++
	}
	answers := make(chan transportOutcome, lanes)
	go func() {
		bs, peer, err := bit(raceCtx, publishOnce)
		answers <- transportOutcome{blocks: bs, peer: peer, err: err}
	}()
	if lanes == 2 {
		go func() {
			bs, lane, err := tr.fetch(raceCtx, root, limit, upstream)
			if err == nil {
				for _, b := range bs {
					if err = publishOnce(b); err != nil {
						break
					}
				}
			}
			answers <- transportOutcome{blocks: bs, peer: "http:" + lane, err: err}
		}()
	}
	errs := make([]error, 0, lanes)
	for range lanes {
		outcome := <-answers
		if outcome.err == nil {
			cancel()
			return outcome.blocks, outcome.peer, nil
		}
		errs = append(errs, outcome.err)
	}
	return nil, "", errors.Join(errs...)
}

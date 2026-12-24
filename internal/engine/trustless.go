package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"

	"ipfs-accelerator/internal/retrieval"
)

const defaultWarmFallbackGateways = "https://ipfs.filebase.io,https://gateway.pinata.cloud"

// warmHTTPRace owns the operator-configured trustless HTTP candidates that used
// to live in fetchd. Upstream keys are symbolic, never caller-selected URLs.
type warmHTTPRace struct {
	enabled   bool
	client    *http.Client
	kubo      *http.Client
	kuboBase  string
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

func warmHTTPRaceFromEnv(kubo *http.Client, kuboBase string) (*warmHTTPRace, error) {
	r := &warmHTTPRace{enabled: os.Getenv("ENGINE_WARM_HTTP_RACE") != "0", client: &http.Client{Transport: &http.Transport{MaxConnsPerHost: 8, IdleConnTimeout: 30 * time.Second}}, kubo: kubo, kuboBase: kuboBase}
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
		result.blocks, err = retrieval.ValidateCARLimit(retrieval.CARJob{CID: root.String(), Car: body}, limit)
	case "readd":
		result.blocks, err = r.readdAndLoad(ctx, root, body, limit)
	default:
		err = errors.New("unknown candidate")
	}
	result.err = err
	return result
}

type addResponse struct {
	Hash string
}

func kuboAdd(ctx context.Context, cl *http.Client, base string, body []byte, version int, rawLeaves, onlyHash bool) (cid.Cid, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	part, err := w.CreateFormFile("file", "image")
	if err != nil {
		return cid.Undef, err
	}
	if _, err = part.Write(body); err != nil {
		return cid.Undef, err
	}
	if err = w.Close(); err != nil {
		return cid.Undef, err
	}
	q := url.Values{}
	q.Set("pin", "false")
	q.Set("quieter", "true")
	q.Set("cid-version", fmt.Sprint(version))
	q.Set("raw-leaves", fmt.Sprint(rawLeaves))
	if onlyHash {
		q.Set("only-hash", "true")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v0/add?"+q.Encode(), &buf)
	if err != nil {
		return cid.Undef, err
	}
	req.Header.Set("Content-Type", w.FormDataContentType())
	res, err := cl.Do(req)
	if err != nil {
		return cid.Undef, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return cid.Undef, err
	}
	if res.StatusCode != 200 || res.Trailer.Get("X-Stream-Error") != "" {
		return cid.Undef, fmt.Errorf("kubo add status %d", res.StatusCode)
	}
	lines := bytes.Split(bytes.TrimSpace(data), []byte("\n"))
	if len(lines) == 0 || len(lines[len(lines)-1]) == 0 {
		return cid.Undef, errors.New("empty kubo add receipt")
	}
	var ack addResponse
	if json.Unmarshal(lines[len(lines)-1], &ack) != nil || ack.Hash == "" {
		return cid.Undef, errors.New("bad kubo add receipt")
	}
	return cid.Decode(ack.Hash)
}

func kuboBlock(ctx context.Context, cl *http.Client, base string, c cid.Cid, limit int) (blocks.Block, error) {
	q := url.Values{}
	q.Set("arg", c.String())
	q.Set("offline", "true")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v0/block/get?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	res, err := cl.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
		return nil, fmt.Errorf("kubo block status %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, int64(limit)+65537))
	if err != nil {
		return nil, err
	}
	if len(data) > limit+65536 {
		return nil, errors.New("local block size")
	}
	got, err := c.Prefix().Sum(data)
	if err != nil {
		return nil, err
	}
	if !got.Equals(c) {
		return nil, errors.New("local block hash mismatch")
	}
	return blocks.NewBlockWithCid(data, c)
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
	matched := false
	for _, combo := range combos {
		got, err := kuboAdd(ctx, r.kubo, r.kuboBase, body, combo.version, combo.rawLeaves, true)
		if err != nil {
			return nil, err
		}
		if got.Equals(root) {
			matched = true
			written, err := kuboAdd(ctx, r.kubo, r.kuboBase, body, combo.version, combo.rawLeaves, false)
			if err != nil {
				return nil, err
			}
			if !written.Equals(root) {
				return nil, errors.New("readd write mismatch")
			}
			break
		}
	}
	if !matched {
		return nil, errors.New("readd_mismatch")
	}
	return r.localDAG(ctx, root, limit)
}

func (r *warmHTTPRace) localDAG(ctx context.Context, root cid.Cid, limit int) ([]blocks.Block, error) {
	found := map[cid.Cid]blocks.Block{}
	seen := map[cid.Cid]bool{}
	encoded := 0
	var walk func(cid.Cid, int) error
	walk = func(c cid.Cid, depth int) error {
		if depth > 8 || seen[c] {
			if depth > 8 {
				return errors.New("local DAG depth")
			}
			return nil
		}
		seen[c] = true
		b, err := kuboBlock(ctx, r.kubo, r.kuboBase, c, limit)
		if err != nil {
			return err
		}
		encoded += len(b.RawData())
		if encoded > limit+65536 || len(found) >= 64 {
			return errors.New("local DAG size")
		}
		found[c] = b
		if c.Type() != cid.DagProtobuf {
			return nil
		}
		nd, err := dag.DecodeProtobuf(b.RawData())
		if err != nil {
			return err
		}
		fs, err := unixfs.FSNodeFromBytes(nd.Data())
		if err != nil || (fs.Type() != unixfs.TFile && fs.Type() != unixfs.TRaw) || fs.FileSize() > uint64(limit) || len(nd.Links()) > 64 {
			return errors.New("unsupported local UnixFS")
		}
		for _, link := range nd.Links() {
			if !supported(link.Cid) {
				return errors.New("unsupported local child")
			}
			if err := walk(link.Cid, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(root, 0); err != nil {
		return nil, err
	}
	return retrieval.ValidateLimit(root, found, limit)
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

package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

type ReadResult struct {
	Status      int
	Body        []byte
	ContentType string
	Winner      string
	Error       string
}

type WarmRequest struct {
	CID      string
	Kind     string
	Source   string
	Priority string
	Upstream string
	Timeout  time.Duration
	MaxBytes int
}

type WarmReceipt struct {
	CID        string
	State      string
	Origin     string
	Priority   string
	PinState   string
	PinPending bool
	Error      string
	FetchMS    int64
	TotalMS    int64
}

type PinReceipt struct {
	CID        string
	State      string
	PinPending bool
	Error      string
}

// Transport is the control-plane boundary into the Go retrieval/pinning engine
// and the private local IPFS node. Implementations may be in-process adapters or
// Unix-socket RPC clients; orchestration code does not own transport racing.
type Transport interface {
	Warm(context.Context, WarmRequest) (WarmReceipt, error)
	Pin(context.Context, string, time.Duration) (PinReceipt, error)
	Present(context.Context, string) (bool, error)
	BlockSize(context.Context, string) (int64, error)
	Read(context.Context, string, string, int) (ReadResult, error)
	FetchIPFS(context.Context, string, string, int) (ReadResult, error)
	ResolvePath(context.Context, string) ([]string, string, error)
	Cat(context.Context, string, int) ([]byte, error)
	PinLocal(context.Context, string, bool, time.Duration) error
	FetchURL(context.Context, string, int) (ReadResult, error)
	Add(context.Context, []byte, string) (string, error)
}

type ProcessorConfig struct {
	FetchTimeout time.Duration
	RaceTimeout  time.Duration
	MetaTimeout  time.Duration
	PinWait      time.Duration
	PathLimit    int
}

type Processor struct {
	store     *Store
	transport Transport
	config    ProcessorConfig
	Trace     map[string]any
}

func NewProcessor(store *Store, transport Transport, config ProcessorConfig) *Processor {
	if config.FetchTimeout == 0 {
		config.FetchTimeout = 20 * time.Second
	}
	if config.RaceTimeout == 0 {
		config.RaceTimeout = 25 * time.Second
	}
	if config.MetaTimeout == 0 {
		config.MetaTimeout = 5 * time.Second
	}
	if config.PinWait == 0 {
		config.PinWait = 45 * time.Second
	}
	if config.PathLimit == 0 {
		config.PathLimit = 4 << 20
	}
	return &Processor{store: store, transport: transport, config: config, Trace: map[string]any{}}
}

func upstreamKey(upstreamGateway string) string {
	switch strings.TrimSuffix(upstreamGateway, "/") {
	case "https://pump.mypinata.cloud":
		return "pump"
	case "https://flap.mypinata.cloud":
		return "flap"
	default:
		return ""
	}
}

func durationMS(start time.Time) int64 { return time.Since(start).Milliseconds() }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func (p *Processor) pinHint(ctx context.Context, cid string) (PinReceipt, bool) {
	ack, err := p.transport.Pin(ctx, cid, 0)
	if err != nil || ack.CID != cid {
		_ = p.store.Incr("pin_engine_miss", 1)
		return PinReceipt{}, false
	}
	_ = p.store.Incr("pin_engine_hint", 1)
	return ack, true
}

type warmResult struct {
	ok          bool
	via         string
	winner      string
	errorText   string
	fetchMS     int64
	totalMS     int64
	pinPending  bool
	contentType string
	body        []byte
}

func (p *Processor) taskSource(cand Candidate) string {
	if cand.Chain != "bsc" && cand.Chain != "solana" {
		return cand.Chain
	}
	if cand.Attempt > 0 {
		return "retry"
	}
	return cand.Chain
}

// warmCID expresses download and pin intent to the engine. It deliberately has
// no Python-style fallback race: the target architecture has exactly one transport owner.
func (p *Processor) warmCID(ctx context.Context, cand Candidate, cid, kind string, timeout time.Duration, maxBytes int) warmResult {
	start := time.Now()
	present, _ := p.transport.Present(ctx, cid)
	if present {
		ack, engineOK := p.pinHint(ctx, cid)
		pending := engineOK && ack.PinPending
		return warmResult{ok: true, via: "local", totalMS: durationMS(start), pinPending: pending}
	}
	source := p.taskSource(cand)
	priority := "confirmed"
	if source == "retry" {
		priority = "background"
	} else if source == "ipni" || source == "platform" {
		priority = "speculative"
	}
	receipt, err := p.transport.Warm(ctx, WarmRequest{
		CID:      cid,
		Kind:     kind,
		Source:   source,
		Priority: priority,
		Upstream: upstreamKey(cand.UpstreamGateway),
		Timeout:  timeout,
		MaxBytes: maxBytes,
	})
	if err != nil || receipt.Error != "" {
		_ = p.store.Incr("direct_miss", 1)
		text := "direct_miss"
		if err != nil {
			text = err.Error()
		} else if receipt.Error != "" {
			text = receipt.Error
		}
		return warmResult{errorText: truncate(text, 180), fetchMS: durationMS(start), totalMS: durationMS(start)}
	}
	_ = p.store.Incr("direct_written", 1)
	_ = p.store.Incr("ipfs_import_direct", 1)
	total := durationMS(start)
	fetch := receipt.FetchMS
	if fetch == 0 {
		fetch = total
	}
	return warmResult{ok: true, via: "direct", winner: receipt.State, fetchMS: fetch, totalMS: total,
		pinPending: receipt.PinPending}
}

func (p *Processor) readLocal(ctx context.Context, cid, path string, maxBytes int) ReadResult {
	r, err := p.transport.Read(ctx, cid, path, maxBytes)
	if err != nil {
		r.Status = 0
		r.Error = err.Error()
	}
	return r
}

func (p *Processor) fetchMetadata(ctx context.Context, cand Candidate) (string, error) {
	ref := cand.MetadataRef
	cidText, path := SplitIPFSRef(ref)
	start := time.Now()
	cacheKey := ""
	if cidText != "" && path == "" {
		cacheKey = CIDIdentityKey(cidText)
	}
	image := ""
	if cacheKey != "" {
		cached, err := p.store.MetadataImage(cacheKey)
		if err != nil {
			return "", err
		}
		if cached != "" {
			image = cached
			p.Trace["meta_cid"] = cidText
			p.Trace["meta_ms"] = durationMS(start)
			p.Trace["meta_via"] = "parse_cache"
			p.Trace["meta_winner"] = "cache"
			p.Trace["meta_status"] = "ok"
			_ = p.store.Incr("metadata_parse_cache_hit", 1)
		}
	}
	if image == "" {
		var body []byte
		if cidText != "" && path == "" {
			p.Trace["meta_cid"] = cidText
			w := p.warmCID(ctx, cand, cidText, "metadata", p.config.MetaTimeout, maxMetaBytes)
			p.Trace["meta_ms"] = w.totalMS
			p.Trace["meta_via"] = w.via
			p.Trace["meta_winner"] = w.winner
			p.Trace["meta_pin_pending"] = w.pinPending
			if w.ok {
				p.Trace["meta_status"] = "ok"
			} else {
				p.Trace["meta_status"] = "failed"
			}
			if w.ok {
				_ = p.store.Incr("meta_pin_ok", 1)
			} else {
				_ = p.store.Incr("meta_pin_failed", 1)
			}
			if !w.ok {
				p.Trace["retryable"] = true
				return "", errors.New("metadata " + w.errorText)
			}
			body = w.body
			if len(body) == 0 {
				lr := p.readLocal(ctx, cidText, "", maxMetaBytes)
				if lr.Status != 200 || len(lr.Body) == 0 {
					return "", fmt.Errorf("metadata local_read %d %s", lr.Status, truncate(lr.Error, 100))
				}
				body = lr.Body
			}
		} else {
			var r ReadResult
			if cidText != "" {
				p.Trace["meta_cid"] = cidText
				_, _ = p.pinHint(ctx, cidText)
				var err error
				r, err = p.transport.FetchIPFS(ctx, ref, cand.UpstreamGateway, maxMetaBytes)
				if err != nil {
					r.Status = 0
					r.Error = err.Error()
				}
			} else {
				var err error
				r, err = p.transport.FetchURL(ctx, ref, maxMetaBytes)
				if err != nil {
					r.Status = 0
					r.Error = err.Error()
				}
			}
			p.Trace["meta_ms"] = durationMS(start)
			p.Trace["meta_via"] = "http"
			p.Trace["meta_winner"] = r.Winner
			if r.Status != 200 || len(r.Body) == 0 {
				p.Trace["retryable"] = cidText != ""
				return "", fmt.Errorf("metadata %d %s", r.Status, truncate(r.Error, 100))
			}
			body = r.Body
		}
		var meta map[string]any
		if err := json.Unmarshal(body, &meta); err != nil {
			return "", err
		}
		image, _ = meta["image"].(string)
		image = strings.TrimSpace(image)
		if image == "" {
			return "", errors.New("metadata has no image")
		}
		if cacheKey != "" {
			cached, err := p.store.MetadataCached(cacheKey, cidText, image)
			if err != nil {
				return "", err
			}
			if cached {
				_ = p.store.Incr("metadata_parse_cache_store", 1)
			}
		}
	}
	verified := SupportedImageRef(image)
	if verified == "" {
		return "", errors.New("unsupported image root")
	}
	return verified, nil
}

func (p *Processor) finish(cand Candidate, key, status, cidText string, nbytes int64, errorText, sourceURL string) error {
	_ = p.store.Incr(cand.Chain+"_"+status, 1)
	var ready *int64
	if cand.SeenMS != 0 && status == "ok" {
		v := nowMS() - cand.SeenMS
		ready = &v
		p.Trace["ready_ms"] = v
	} else {
		delete(p.Trace, "ready_ms")
	}
	if err := p.store.ImageDone(key, status, cidText, nbytes, errorText, sourceURL); err != nil {
		return err
	}
	metaCID, _ := p.Trace["meta_cid"].(string)
	metaStatus, _ := p.Trace["meta_status"].(string)
	return p.store.TokenDone(cand, key, status, cidText, sourceURL, metaCID, metaStatus, ready)
}

func (p *Processor) Process(ctx context.Context, cand Candidate) (bool, error) {
	p.Trace = map[string]any{}
	if cand.Chain == "bsc" || cand.Chain == "solana" {
		p.Trace["task_source"] = p.taskSource(cand)
	}
	if err := p.store.Incr("candidates_seen", 1); err != nil {
		return false, err
	}
	ref := cand.ImageRef
	if cand.MetadataRef != "" {
		image, err := p.fetchMetadata(ctx, cand)
		if err != nil {
			_ = p.store.Incr("metadata_failed", 1)
			if finishErr := p.finish(cand, "meta:"+cand.Key, "failed", "", 0, truncate(err.Error(), 180), cand.MetadataRef); finishErr != nil {
				return false, finishErr
			}
			return false, nil
		}
		ref = image
	}
	if ref == "" {
		if err := p.finish(cand, "img:"+cand.Key, "failed", "", 0, "empty_image_ref", ""); err != nil {
			return false, err
		}
		return false, nil
	}
	key := ImageKey(ref)
	prior, priorOK, err := p.store.ImageRow(key)
	if err != nil {
		return false, err
	}
	cidText, path := SplitIPFSRef(ref)
	p.Trace["image_cid"] = cidText
	if path == "" && priorOK && prior.Status == "ok" {
		existingCID := cidText
		if existingCID == "" {
			existingCID = prior.CID
		}
		if existingCID != "" {
			present, _ := p.transport.Present(ctx, existingCID)
			if present {
				_ = p.store.Incr("images_dedup_hit", 1)
				p.Trace["image_via"] = "dedup"
				ack, engineOK := p.pinHint(ctx, existingCID)
				p.Trace["pin_pending"] = engineOK && ack.PinPending
				if err := p.finish(cand, key, "ok", existingCID, prior.Bytes, "", ref); err != nil {
					return false, err
				}
				return true, nil
			}
		}
	}
	if cidText != "" && path == "" {
		return p.processCIDImage(ctx, cand, key, cidText, ref)
	}
	if cidText != "" {
		return p.processCIDPathImage(ctx, cand, key, cidText, ref, prior, priorOK)
	}
	return p.processURLImage(ctx, cand, key, ref)
}

func (p *Processor) processCIDImage(ctx context.Context, cand Candidate, key, cidText, ref string) (bool, error) {
	w := p.warmCID(ctx, cand, cidText, "image", p.config.RaceTimeout, maxImageBytes)
	p.Trace["image_ms"] = w.fetchMS
	p.Trace["pin_ms"] = int64(0)
	p.Trace["pin_pending"] = w.pinPending
	p.Trace["image_via"] = w.via
	p.Trace["image_winner"] = w.winner
	if !w.ok {
		p.Trace["retryable"] = true
		if err := p.finish(cand, key, "failed", cidText, 0, truncate(w.errorText, 180), ref); err != nil {
			return false, err
		}
		return false, nil
	}
	body, contentType := w.body, w.contentType
	if len(body) == 0 {
		lr := p.readLocal(ctx, cidText, "", maxImageBytes)
		body, contentType = lr.Body, lr.ContentType
	}
	if !LooksLikeImage(body, contentType) {
		if err := p.finish(cand, key, "failed", cidText, int64(len(body)), "not_image", ref); err != nil {
			return false, err
		}
		return false, nil
	}
	if w.via == "local" {
		_ = p.store.Incr("images_local_hit", 1)
	}
	if err := p.finish(cand, key, "ok", cidText, int64(len(body)), "", ref); err != nil {
		return false, err
	}
	return true, nil
}

func (p *Processor) processCIDPathImage(ctx context.Context, cand Candidate, key, cidText, ref string, prior ImageRow, priorOK bool) (bool, error) {
	_ = prior
	_ = priorOK
	normalized := ImagePathRef(ref)
	if normalized == "" {
		if err := p.finish(cand, key, "failed", cidText, 0, "unsupported_path", ref); err != nil {
			return false, err
		}
		return false, nil
	}
	p.Trace["image_via"] = "unixfs_path"
	fail := func(errorText string, retryable bool) (bool, error) {
		if retryable {
			p.Trace["retryable"] = true
		}
		if err := p.finish(cand, key, "failed", cidText, 0, truncate(errorText, 180), normalized); err != nil {
			return false, err
		}
		return false, nil
	}
	dirs, child, err := p.transport.ResolvePath(ctx, normalized)
	if err != nil {
		return fail("path_resolve:"+truncate(err.Error(), 120), true)
	}
	limit := p.config.PathLimit
	pinned := false
	if _, err := p.transport.BlockSize(ctx, child); err == nil {
		if err := p.transport.PinLocal(ctx, child, true, 4*time.Second); err == nil {
			pinned = true
		}
	}
	started := time.Now()
	if !pinned {
		childCand := cand
		childCand.UpstreamGateway = ""
		w := p.warmCID(ctx, childCand, child, "image", p.config.RaceTimeout, limit)
		p.Trace["image_ms"] = w.fetchMS
		p.Trace["pin_ms"] = int64(0)
		p.Trace["image_winner"] = w.winner
		pinned = w.ok
	} else {
		p.Trace["image_ms"] = durationMS(started)
		p.Trace["pin_ms"] = int64(0)
	}
	cidText, path := SplitIPFSRef(normalized)
	decodedPath, err := url.PathUnescape(path)
	if err != nil {
		return fail("invalid_path_image", false)
	}
	body, err := p.transport.Cat(ctx, "/ipfs/"+cidText+decodedPath, limit+1)
	if err != nil {
		return fail("path_cat:"+truncate(err.Error(), 120), true)
	}
	childCID, _, childOK := decodeCID(child)
	rawChild := childOK && childCID.Type() == codecRaw
	if len(body) > limit || !LooksLikeImage(body[:min(len(body), maxImageBytes)], "") ||
		(rawChild && !verifyBlock(child, body)) {
		return fail("invalid_path_image", false)
	}
	if !pinned {
		if err := p.transport.PinLocal(ctx, child, true, 4*time.Second); err != nil {
			return fail("path_pin:"+truncate(err.Error(), 120), true)
		}
	}
	for _, directory := range dirs {
		if err := p.transport.PinLocal(ctx, directory, false, 4*time.Second); err != nil {
			return fail("path_pin_directory:"+truncate(err.Error(), 120), true)
		}
	}
	_ = p.store.Incr("unixfs_path_ready", 1)
	if err := p.finish(cand, key, "ok", cidText, int64(len(body)), "", normalized); err != nil {
		return false, err
	}
	return true, nil
}

func (p *Processor) processURLImage(ctx context.Context, cand Candidate, key, ref string) (bool, error) {
	r, err := p.transport.FetchURL(ctx, ref, maxImageBytes)
	if err != nil {
		r.Status = 0
		r.Error = err.Error()
	}
	p.Trace["image_via"] = "https"
	if r.Status != 200 {
		if finishErr := p.finish(cand, key, "failed", "", 0, fmt.Sprintf("origin_http_%d", r.Status), ref); finishErr != nil {
			return false, finishErr
		}
		return false, nil
	}
	if !LooksLikeImage(r.Body, r.ContentType) {
		if err := p.finish(cand, key, "failed", "", int64(len(r.Body)), "not_image", ref); err != nil {
			return false, err
		}
		return false, nil
	}
	filename := cand.Symbol
	if filename == "" {
		filename = "image"
	}
	filename = strings.ReplaceAll(filename, "/", "_")
	if len(filename) > 40 {
		filename = filename[:40]
	}
	newCID, err := p.transport.Add(ctx, r.Body, filename)
	if err != nil {
		if finishErr := p.finish(cand, key, "failed", "", int64(len(r.Body)), "ipfs_add:"+truncate(err.Error(), 120), ref); finishErr != nil {
			return false, finishErr
		}
		return false, nil
	}
	if err := p.finish(cand, key, "ok", newCID, int64(len(r.Body)), "", ref); err != nil {
		return false, err
	}
	return true, nil
}

func RetryDelay(fast []time.Duration, slowBase time.Duration, retryMax, attempt int, retryable bool) (time.Duration, bool) {
	if !retryable {
		fast = nil
	}
	if attempt <= len(fast) {
		return fast[attempt-1], true
	}
	slow := attempt - len(fast)
	if slow <= retryMax {
		return time.Duration(slow) * slowBase, true
	}
	return 0, false
}

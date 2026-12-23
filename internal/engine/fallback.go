package engine

import (
	"context"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

type rawFallback struct {
	host       string
	reserve    func(context.Context) bool
	whole      bool
	wholeLimit int
	leaf       bool
	log        *slog.Logger
	client     *http.Client
	slots      chan struct{}
	stopped    atomic.Bool
	store      func(context.Context, blocks.Block) error
	delay      time.Duration
}

func newFallback() *rawFallback {
	return &rawFallback{log: slog.Default(),
		client: &http.Client{Transport: &http.Transport{DisableCompression: true, MaxConnsPerHost: 2, IdleConnTimeout: 30 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Timeout: 3 * time.Second},
		slots: make(chan struct{}, 2), delay: 1500 * time.Millisecond}
}

func fallbackDelayFromEnv() (time.Duration, error) {
	n, err := envBoundedInt("GATEWAY_FILEBASE_FALLBACK_MS", 1500, 0, 5000)
	return time.Duration(n) * time.Millisecond, err
}

// Never substitute a DAG root's encoded bytes for a UnixFS file.
func singleFile(c cid.Cid, data []byte) ([]byte, blocks.Block) {
	if !supported(c) || len(data) == 0 || len(data) > maxBytes {
		return nil, nil
	}
	got, err := c.Prefix().Sum(data)
	if err != nil || !got.Equals(c) {
		return nil, nil
	}
	b, err := blocks.NewBlockWithCid(data, c)
	if err != nil {
		return nil, nil
	}
	if c.Type() == cid.Raw {
		return data, b
	}
	file, err := fileBytes(c, []blocks.Block{b})
	if err != nil || len(file) == 0 {
		return nil, nil
	}
	return file, b
}

func (f *rawFallback) get(ctx context.Context, c cid.Cid) ([]byte, string) {
	return f.read(ctx, c, nil)
}
func (f *rawFallback) read(ctx context.Context, c cid.Cid, plan *flatPlan) ([]byte, string) {
	return f.readQueued(ctx, c, plan, 0)
}
func (f *rawFallback) readQueued(ctx context.Context, c cid.Cid, plan *flatPlan, wait time.Duration) ([]byte, string) {
	if f.stopped.Load() {
		return nil, "disabled"
	}
	select {
	case f.slots <- struct{}{}:
	default:
		if wait <= 0 {
			return nil, "busy"
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, "canceled"
		case <-timer.C:
			return nil, "busy"
		case f.slots <- struct{}{}:
		}
		if f.stopped.Load() || ctx.Err() != nil {
			<-f.slots
			return nil, "disabled"
		}
	}
	release := true
	defer func() {
		if release {
			<-f.slots
		}
	}()
	data, reason := f.download(ctx, c, plan)
	if reason != "" {
		return nil, reason
	}
	if plan != nil {
		if !plan.verify(data) {
			return nil, "file_invalid"
		}
		return data, "file_verified"
	}
	body, b := singleFile(c, data)
	if b == nil {
		if f.whole && f.wholeLimit > 0 && c.Type() == cid.DagProtobuf && len(data) <= maxBytes && supported(c) {
			// A raw root alone is never delivered as an image. planFile validates
			// its hash, size, link types and lengths before any second GET.
			root, err := blocks.NewBlockWithCid(data, c)
			if err == nil {
				temp := flight{progress: []blocks.Block{root}}
				if flat := temp.planFile(c, f.wholeLimit); flat != nil {
					file, why := f.download(ctx, c, flat)
					if why != "" {
						return nil, why
					}
					if !flat.verify(file) {
						return nil, "file_invalid"
					}
					return file, "root_and_file_verified"
				}
			}
		}
		return nil, "invalid_or_multiblock"
	}
	if f.store != nil {
		release = false
		go func() {
			defer func() { <-f.slots }()
			write, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			if err := f.store(write, b); err != nil {
				f.log.Warn("fallback_write_failed", "cid", c.String())
			}
		}()
	}
	return body, "ok"
}

// The caller holds exactly one admission slot, even when a verified root
// permits a second request for its file. Every paid request reserves separately.
func (f *rawFallback) download(ctx context.Context, c cid.Cid, plan *flatPlan) ([]byte, string) {
	if ctx.Err() != nil {
		return nil, "canceled"
	}
	if f.stopped.Load() {
		return nil, "disabled"
	}
	url := "https://ipfs.filebase.io/ipfs/" + c.String()
	if f.host != "" {
		if f.reserve == nil || !f.reserve(ctx) {
			return nil, "budget"
		}
		url = "https://" + f.host + "/ipfs/" + c.String()
	}
	limit := int64(maxBytes)
	if plan == nil {
		url += "?format=raw"
	} else {
		limit = int64(plan.size)
	}
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, "request"
	}
	if plan == nil {
		req.Header.Set("Accept", "application/vnd.ipld.raw")
	}
	req.Header.Set("User-Agent", "ipfs-accelerator/0.4")
	res, err := f.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, "canceled"
		}
		return nil, "transport"
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 401, 403, 429:
		f.stopped.Store(true)
		return nil, "halt"
	case 200:
	default:
		return nil, "miss"
	}
	if res.ContentLength > limit || res.Header.Get("Content-Range") != "" {
		return nil, "invalid"
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || res.Trailer.Get("X-Stream-Error") != "" {
		return nil, "read"
	}
	return data, ""
}

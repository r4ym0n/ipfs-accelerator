package engine

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

type rawFallback struct {
	host    string
	reserve func(context.Context) bool
	log     *slog.Logger
	client  *http.Client
	slots   chan struct{}
	stopped atomic.Bool
	store   func(context.Context, blocks.Block) error
	delay   time.Duration
}

func newFallback() *rawFallback {
	return &rawFallback{log: slog.Default(),
		client: &http.Client{Transport: &http.Transport{DisableCompression: true, MaxConnsPerHost: 2, IdleConnTimeout: 30 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Timeout: 3 * time.Second},
		slots: make(chan struct{}, 2), delay: 1500 * time.Millisecond}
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
	if f.stopped.Load() {
		return nil, "disabled"
	}
	select {
	case f.slots <- struct{}{}:
	default:
		return nil, "busy"
	}
	release := true
	defer func() {
		if release {
			<-f.slots
		}
	}()
	data, reason := f.download(ctx, c)
	if reason != "" {
		return nil, reason
	}
	body, b := singleFile(c, data)
	if b == nil {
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

// The caller holds exactly one admission slot. Every paid request reserves separately.
func (f *rawFallback) download(ctx context.Context, c cid.Cid) ([]byte, string) {
	if ctx.Err() != nil {
		return nil, "canceled"
	}
	if f.stopped.Load() {
		return nil, "disabled"
	}
	if f.host == "" {
		return nil, "disabled"
	}
	if f.reserve == nil || !f.reserve(ctx) {
		return nil, "budget"
	}
	url := "https://" + f.host + "/ipfs/" + c.String() + "?format=raw"
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, "request"
	}
	req.Header.Set("Accept", "application/vnd.ipld.raw")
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
	if res.ContentLength > int64(maxBytes) || res.Header.Get("Content-Range") != "" {
		return nil, "invalid"
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, int64(maxBytes)+1))
	if err != nil || res.Trailer.Get("X-Stream-Error") != "" {
		return nil, "read"
	}
	return data, ""
}

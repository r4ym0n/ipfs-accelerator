// Package race implements a small verified retrieval race across local Kubo gateways.
package race

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	car "github.com/ipld/go-car/v2"
)

const (
	MaxBytes    = 4 << 20
	maxCarBytes = MaxBytes + 128<<10
)

type Lane struct {
	Name string
	Base string
}

type Result struct {
	CID          string `json:"cid"`
	Winner       string `json:"winner,omitempty"`
	Blocks       int    `json:"blocks,omitempty"`
	PayloadBytes int    `json:"payload_bytes,omitempty"`
	CarBytes     int    `json:"car_bytes,omitempty"`
	ElapsedMS    int64  `json:"elapsed_ms,omitempty"`
	Cache        bool   `json:"cache"`
	Payload      []byte `json:"-"`
}

type laneResult struct {
	lane    string
	payload []byte
	blocks  int
	carLen  int
	elapsed time.Duration
	err     error
}

type countWriter struct{ n *int64 }

func (w countWriter) Write(p []byte) (int, error) {
	*w.n += int64(len(p))
	return len(p), nil
}

type laneStats struct {
	Attempts  uint64 `json:"attempts"`
	Wins      uint64 `json:"wins"`
	Failures  uint64 `json:"failures"`
	Cancelled uint64 `json:"cancelled"`
	Timeouts  uint64 `json:"timeouts"`
	CarBytes  uint64 `json:"car_bytes"`
}

type call struct {
	done chan struct{}
	res  Result
	err  error
}

type Fetcher struct {
	lanes   []Lane
	client  *http.Client
	timeout time.Duration
	cache   string
	events  *os.File

	mu       sync.Mutex
	stats    map[string]*laneStats
	inflight map[cid.Cid]*call
	eventsMu sync.Mutex
	sem      chan struct{}
}

func CheckLane(l Lane) error {
	if len(l.Name) == 0 || len(l.Name) > 24 || strings.ContainsAny(l.Name, ",= /") {
		return errors.New("invalid lane name")
	}
	u, err := url.Parse(strings.TrimSuffix(l.Base, "/"))
	if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Port() == "" {
		return errors.New("lane must be an http loopback base URL with a port and no path")
	}
	host := u.Hostname()
	if host != "localhost" {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return errors.New("lane host must be loopback")
		}
	}
	return nil
}

func NewFetcher(lanes []Lane, cache string, timeout time.Duration, events *os.File, maxRaces int) (*Fetcher, error) {
	if len(lanes) == 0 || len(lanes) > 8 {
		return nil, errors.New("expected 1 to 8 lanes")
	}
	seen := map[string]bool{}
	stats := map[string]*laneStats{}
	for _, l := range lanes {
		l.Base = strings.TrimSuffix(l.Base, "/")
		if err := CheckLane(l); err != nil {
			return nil, fmt.Errorf("%s: %w", l.Name, err)
		}
		if seen[l.Name] {
			return nil, errors.New("duplicate lane")
		}
		seen[l.Name] = true
		stats[l.Name] = &laneStats{}
	}
	if timeout <= 0 {
		timeout = 8 * time.Second
	}
	if maxRaces <= 0 {
		maxRaces = 4
	}
	if err := os.MkdirAll(cache, 0700); err != nil {
		return nil, err
	}
	return &Fetcher{
		lanes: lanes,
		client: &http.Client{Transport: &http.Transport{
			MaxConnsPerHost: 8,
			IdleConnTimeout: 20 * time.Second,
		}},
		timeout:  timeout,
		cache:    cache,
		events:   events,
		stats:    stats,
		inflight: map[cid.Cid]*call{},
		sem:      make(chan struct{}, maxRaces),
	}, nil
}

func Supported(c cid.Cid) bool {
	p := c.Prefix()
	return p.MhType == 0x12 && p.MhLength == 32 && (c.Type() == cid.Raw || c.Type() == cid.DagProtobuf)
}

func (f *Fetcher) cachePath(c cid.Cid) string {
	return filepath.Join(f.cache, c.String())
}

func (f *Fetcher) cached(c cid.Cid) ([]byte, bool) {
	b, err := os.ReadFile(f.cachePath(c))
	return b, err == nil && len(b) <= MaxBytes
}

func (f *Fetcher) store(c cid.Cid, payload []byte) error {
	tmp, err := os.CreateTemp(f.cache, ".tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err = tmp.Write(payload); err == nil {
		err = tmp.Close()
	} else {
		tmp.Close()
	}
	if err != nil {
		return err
	}
	if err = os.Chmod(name, 0600); err != nil {
		return err
	}
	return os.Rename(name, f.cachePath(c))
}

func (f *Fetcher) Fetch(ctx context.Context, c cid.Cid) (Result, error) {
	if !Supported(c) {
		return Result{}, errors.New("unsupported CID")
	}
	if payload, ok := f.cached(c); ok {
		return Result{CID: c.String(), Payload: payload, PayloadBytes: len(payload), Cache: true}, nil
	}
	f.mu.Lock()
	if x := f.inflight[c]; x != nil {
		f.mu.Unlock()
		select {
		case <-x.done:
			return x.res, x.err
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
	}
	x := &call{done: make(chan struct{})}
	f.inflight[c] = x
	f.mu.Unlock()
	go f.run(c, x)
	select {
	case <-x.done:
		return x.res, x.err
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

func (f *Fetcher) run(c cid.Cid, x *call) {
	f.sem <- struct{}{}
	defer func() { <-f.sem }()
	defer func() {
		f.mu.Lock()
		delete(f.inflight, c)
		f.mu.Unlock()
		close(x.done)
	}()
	if payload, ok := f.cached(c); ok {
		x.res = Result{CID: c.String(), Payload: payload, PayloadBytes: len(payload), Cache: true}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), f.timeout)
	defer cancel()
	res, err := f.compete(ctx, c)
	if err == nil {
		_ = f.store(c, res.Payload)
	}
	x.res, x.err = res, err
	f.record(res, err)
}

func (f *Fetcher) record(res Result, err error) {
	if f.events == nil {
		return
	}
	m := map[string]any{"at": time.Now().UTC().Format(time.RFC3339Nano), "cid": res.CID, "cache": res.Cache}
	if err != nil {
		m["error"] = err.Error()
	} else {
		m["winner"] = res.Winner
		m["elapsed_ms"] = res.ElapsedMS
		m["blocks"] = res.Blocks
		m["payload_bytes"] = res.PayloadBytes
		m["car_bytes"] = res.CarBytes
	}
	line, e := json.Marshal(m)
	if e != nil {
		return
	}
	f.eventsMu.Lock()
	defer f.eventsMu.Unlock()
	_, _ = f.events.Write(append(line, '\n'))
}

func (f *Fetcher) note(name string, update func(*laneStats)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	update(f.stats[name])
}

func (f *Fetcher) compete(ctx context.Context, c cid.Cid) (Result, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan laneResult, len(f.lanes))
	for _, lane := range f.lanes {
		lane := lane
		f.note(lane.Name, func(s *laneStats) { s.Attempts++ })
		go func() {
			answers <- f.fetchLane(ctx, lane, c)
		}()
	}
	started := time.Now()
	errs := make([]string, 0, len(f.lanes))
	for range f.lanes {
		select {
		case <-ctx.Done():
			return Result{CID: c.String()}, ctx.Err()
		case r := <-answers:
			if r.err == nil {
				cancel()
				f.note(r.lane, func(s *laneStats) { s.Wins++ })
				return Result{CID: c.String(), Winner: r.lane, Blocks: r.blocks, PayloadBytes: len(r.payload), CarBytes: r.carLen, ElapsedMS: time.Since(started).Milliseconds(), Payload: r.payload}, nil
			}
			errs = append(errs, r.lane+": "+r.err.Error())
		}
	}
	return Result{CID: c.String()}, errors.New(strings.Join(errs, "; "))
}

func (f *Fetcher) fetchLane(ctx context.Context, lane Lane, c cid.Cid) (out laneResult) {
	started := time.Now()
	out.lane = lane.Name
	defer func() {
		out.elapsed = time.Since(started)
		f.note(lane.Name, func(s *laneStats) {
			if out.err != nil {
				if errors.Is(out.err, context.DeadlineExceeded) {
					s.Timeouts++
				} else if errors.Is(out.err, context.Canceled) {
					s.Cancelled++
				} else {
					s.Failures++
				}
			}
			s.CarBytes += uint64(out.carLen)
		})
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, lane.Base+"/ipfs/"+c.String()+"?format=car", nil)
	if err != nil {
		out.err = err
		return
	}
	req.Header.Set("Accept", "application/vnd.ipld.car")
	req.Header.Set("User-Agent", "ipfs-raceproxy/0.1")
	res, err := f.client.Do(req)
	if err != nil {
		out.err = err
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
		out.err = fmt.Errorf("gateway status %d", res.StatusCode)
		return
	}
	var received int64
	counter := countWriter{n: &received}
	data, err := io.ReadAll(io.LimitReader(io.TeeReader(res.Body, counter), maxCarBytes+1))
	out.carLen = int(received)
	if err != nil {
		out.err = err
		return
	}
	if len(data) > maxCarBytes {
		out.err = errors.New("CAR size")
		return
	}
	out.payload, out.blocks, out.err = ValidateCAR(c, data, MaxBytes)
	return
}

func ValidateCAR(root cid.Cid, data []byte, maxBytes int) ([]byte, int, error) {
	if !Supported(root) {
		return nil, 0, errors.New("unsupported root")
	}
	if len(data) == 0 || len(data) > maxCarBytes {
		return nil, 0, errors.New("CAR size")
	}
	br, err := car.NewBlockReader(bytes.NewReader(data), car.MaxAllowedSectionSize(uint64(maxBytes+128)))
	if err != nil {
		return nil, 0, err
	}
	if len(br.Roots) != 1 || !root.Equals(br.Roots[0]) {
		return nil, 0, errors.New("unexpected CAR root")
	}
	found := map[cid.Cid]blocks.Block{}
	total := 0
	for {
		b, err := br.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, 0, err
		}
		c := b.Cid()
		if !Supported(c) || found[c] != nil || len(found) >= 64 {
			return nil, 0, errors.New("invalid block set")
		}
		total += len(b.RawData())
		if total > maxBytes+(128<<10) {
			return nil, 0, errors.New("block bytes")
		}
		found[c] = b
	}
	if err := validateDag(root, found, maxBytes); err != nil {
		return nil, 0, err
	}
	payload, err := extractFile(root, found, maxBytes)
	if err != nil {
		return nil, 0, err
	}
	return payload, len(found), nil
}

func validateDag(root cid.Cid, found map[cid.Cid]blocks.Block, maxBytes int) error {
	seen := map[cid.Cid]bool{}
	var walk func(cid.Cid, int) error
	walk = func(c cid.Cid, depth int) error {
		if depth > 8 || found[c] == nil {
			return errors.New("missing block or depth")
		}
		if seen[c] {
			return nil
		}
		seen[c] = true
		if c.Type() == cid.Raw {
			return nil
		}
		nd, err := dag.DecodeProtobuf(found[c].RawData())
		if err != nil {
			return err
		}
		fs, err := unixfs.FSNodeFromBytes(nd.Data())
		if err != nil {
			return err
		}
		if (fs.Type() != unixfs.TFile && fs.Type() != unixfs.TRaw) || fs.FileSize() > uint64(maxBytes) || len(nd.Links()) > 64 {
			return errors.New("unsupported UnixFS")
		}
		for _, link := range nd.Links() {
			if !Supported(link.Cid) {
				return errors.New("unsupported child")
			}
			if err := walk(link.Cid, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(root, 0); err != nil {
		return err
	}
	if len(seen) != len(found) {
		return errors.New("unrelated blocks")
	}
	return nil
}

func extractFile(root cid.Cid, found map[cid.Cid]blocks.Block, maxBytes int) ([]byte, error) {
	var buf bytes.Buffer
	refs := 0
	n, err := writeFileNode(root, found, 0, maxBytes, &refs, &buf)
	if err != nil {
		return nil, err
	}
	if n > maxBytes || buf.Len() != n {
		return nil, errors.New("file size")
	}
	return buf.Bytes(), nil
}

func writeFileNode(c cid.Cid, found map[cid.Cid]blocks.Block, depth, maxBytes int, refs *int, buf *bytes.Buffer) (int, error) {
	(*refs)++
	if *refs > 4096 || depth > 8 || found[c] == nil {
		return 0, errors.New("missing block, depth, or reference budget")
	}
	b := found[c]
	if c.Type() == cid.Raw {
		if buf.Len()+len(b.RawData()) > maxBytes {
			return 0, errors.New("file size")
		}
		buf.Write(b.RawData())
		return len(b.RawData()), nil
	}
	nd, err := dag.DecodeProtobuf(b.RawData())
	if err != nil {
		return 0, err
	}
	fs, err := unixfs.FSNodeFromBytes(nd.Data())
	if err != nil {
		return 0, err
	}
	if buf.Len()+len(fs.Data()) > maxBytes {
		return 0, errors.New("file size")
	}
	buf.Write(fs.Data())
	total := len(fs.Data())
	for _, link := range nd.Links() {
		n, err := writeFileNode(link.Cid, found, depth+1, maxBytes, refs, buf)
		if err != nil {
			return 0, err
		}
		total += n
	}
	if uint64(total) != fs.FileSize() {
		return 0, errors.New("UnixFS size mismatch")
	}
	return total, nil
}

func (f *Fetcher) Stats() map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	rows := make(map[string]laneStats, len(f.stats))
	for name, s := range f.stats {
		rows[name] = *s
	}
	return map[string]any{"lanes": rows, "inflight": len(f.inflight)}
}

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
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

type acquire func(cid.Cid, bool) (*flight, string)
type gatewayReader struct {
	base    string
	client  *http.Client
	acquire acquire
	slots   chan struct{}
	log     *slog.Logger
}

func newGateway(base string, start acquire) (http.Handler, error) {
	u, e := url.Parse(base)
	if e != nil || u.Scheme != "http" || !localKuboHost(u.Hostname()) || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return nil, errors.New("invalid local Kubo gateway")
	}
	cl := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 24, MaxIdleConnsPerHost: 16, IdleConnTimeout: 30 * time.Second, DisableCompression: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &gatewayReader{base, cl, start, make(chan struct{}, 24), slog.New(slog.NewJSONHandler(os.Stdout, nil))}, nil
}

// Fetch already verified every hash and checked DAG reachability. Preserve link
// order and multiplicity when a UnixFS file reuses the same child block.
func fileBytes(root cid.Cid, bs []blocks.Block) ([]byte, error) {
	byID := make(map[cid.Cid]blocks.Block, len(bs))
	for _, b := range bs {
		byID[b.Cid()] = b
	}
	var out bytes.Buffer
	visits := 0
	bad := errors.New("invalid UnixFS file")
	var appendNode func(cid.Cid, int) error
	appendNode = func(c cid.Cid, depth int) error {
		visits++
		b := byID[c]
		if b == nil || depth > 8 || visits > 512 {
			return bad
		}
		start := out.Len()
		data := b.RawData()
		if c.Type() == cid.Raw {
			if len(data) > maxBytes-start {
				return bad
			}
			out.Write(data)
			return nil
		}
		nd, err := dag.DecodeProtobuf(data)
		if err != nil {
			return bad
		}
		fs, err := unixfs.FSNodeFromBytes(nd.Data())
		if err != nil || (fs.Type() != unixfs.TFile && fs.Type() != unixfs.TRaw) || fs.FileSize() > uint64(maxBytes-start) || len(fs.Data()) > maxBytes-start || len(fs.BlockSizes()) != len(nd.Links()) {
			return bad
		}
		out.Write(fs.Data())
		for i, l := range nd.Links() {
			before := out.Len()
			if appendNode(l.Cid, depth+1) != nil || uint64(out.Len()-before) != fs.BlockSizes()[i] {
				return bad
			}
		}
		if uint64(out.Len()-start) != fs.FileSize() {
			return bad
		}
		return nil
	}
	if err := appendNode(root, 0); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

type gatewayReply struct {
	data   []byte
	status int
}

func (g *gatewayReader) native(ctx context.Context, c cid.Cid) gatewayReply {
	fail := gatewayReply{status: 502}
	req, err := http.NewRequestWithContext(ctx, "GET", g.base+"/ipfs/"+c.String(), nil)
	if err != nil {
		return fail
	}
	res, err := g.client.Do(req)
	if err != nil {
		return fail
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		if res.StatusCode == 404 || res.StatusCode == 410 || res.StatusCode == 429 || res.StatusCode == 504 {
			fail.status = res.StatusCode
		}
		return fail
	}
	if res.ContentLength > maxBytes {
		return gatewayReply{status: 413}
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if err != nil || res.Trailer.Get("X-Stream-Error") != "" || res.Header.Get("Content-Range") != "" {
		return fail
	}
	if len(data) > maxBytes {
		return gatewayReply{status: 413}
	}
	if c.Type() == cid.Raw {
		got, e := c.Prefix().Sum(data)
		if e != nil || !got.Equals(c) {
			return fail
		}
	}
	return gatewayReply{data, 200}
}

func (g *gatewayReader) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" && r.Method != "HEAD" {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "read only", 405)
		return
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/ipfs/")
	if !ok || len(key) > 128 || strings.Contains(key, "/") || r.URL.RawQuery != "" || r.URL.RawPath != "" || r.ContentLength != 0 {
		http.NotFound(w, r)
		return
	}
	c, err := cid.Decode(key)
	if err != nil || !supported(c) {
		http.Error(w, "unsupported CID", 400)
		return
	}
	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	default:
		http.Error(w, "busy", 503)
		return
	}
	t := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	native := make(chan gatewayReply, 1)
	go func() { native <- g.native(ctx, c) }()
	// Join an existing task immediately. Defer a fresh WAN request for local hits.
	f, state := g.acquire(c, true)
	var done <-chan struct{}
	var grace <-chan time.Time
	if f != nil {
		done = f.done
	} else {
		state = "kubo_first"
		grace = time.After(5 * time.Millisecond)
	}
	var reply gatewayReply
	winner := "none"
	var written, age int64
	observe := func() {
		if f != nil {
			written = f.bytes.Load()
			age = time.Since(f.started).Milliseconds()
		}
	}
	observe()
	for native != nil || done != nil || grace != nil {
		select {
		case <-ctx.Done():
			reply = gatewayReply{status: 504}
		case result := <-native:
			native = nil
			reply = result
			if result.status == 200 {
				winner = "kubo"
				break
			}
			if result.status == 413 {
				break
			}
			if grace == nil {
				continue
			}
			// An early Kubo failure should not consume the grace period.
			f, state = g.acquire(c, false)
			grace = nil
			if f != nil {
				done = f.done
				observe()
			}
			continue
		case <-grace:
			grace = nil
			f, state = g.acquire(c, false)
			if f != nil {
				done = f.done
				observe()
			}
			continue
		case <-done:
			done = nil
			if f.err != nil {
				continue
			}
			body, e := fileBytes(c, f.blocks)
			if e != nil {
				continue
			}
			reply = gatewayReply{body, 200}
			winner = "bitswap"
		}
		break
	}
	cancel()
	h := w.Header()
	h.Set("X-Accelerator-Flight", state)
	h.Set("X-Accelerator-Winner", winner)
	h.Set("X-Accelerator-Written", strconv.FormatInt(written, 10))
	h.Set("X-Accelerator-Age", strconv.FormatInt(age, 10))
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "default-src 'none'; sandbox")
	g.log.Info("gateway_read", "cid", c.String(), "flight", state, "winner", winner, "written", written, "age_ms", age, "fetch_status", reply.status, "bytes", len(reply.data), "fetch_ms", time.Since(t).Milliseconds())
	if reply.status != 200 {
		http.Error(w, http.StatusText(reply.status), reply.status)
		return
	}
	typ := http.DetectContentType(reply.data)
	if len(reply.data) <= 1<<20 && json.Valid(reply.data) {
		typ = "application/json"
	}
	h.Set("Content-Type", typ)
	h.Set("ETag", strconv.Quote(c.String()))
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(reply.data))
}

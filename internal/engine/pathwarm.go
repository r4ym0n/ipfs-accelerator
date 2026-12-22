package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

type pathWarmer struct {
	paths  *pathReader
	api    string
	slots  chan struct{}
	store  func(context.Context, blocks.Block) error
	launch func(cid.Cid)
}
type pathReceipt struct {
	Child       string
	Directories []string
}

// A URL is only a source of a CID and names. Never send a request to its host.
func imagePath(ref string) (cid.Cid, []string) {
	if len(ref) > 4096 {
		return cid.Undef, nil
	}
	u, e := url.Parse(ref)
	if e != nil || u.User != nil || u.RawPath != "" {
		return cid.Undef, nil
	}
	var key string
	switch {
	case u.Scheme == "ipfs":
		key = u.Host + u.Path
	case (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && strings.HasPrefix(u.Path, "/ipfs/"):
		key = strings.TrimPrefix(u.Path, "/ipfs/")
	case u.Scheme == "" && u.Host == "":
		key = strings.TrimPrefix(u.Path, "/ipfs/")
	default:
		return cid.Undef, nil
	}
	parts, ok := safeSegments(key)
	if !ok || len(parts) < 2 {
		return cid.Undef, nil
	}
	c, e := cid.Decode(parts[0])
	if e != nil || c.Type() != cid.DagProtobuf || !supported(c) {
		return cid.Undef, nil
	}
	return c, parts[1:]
}

// Keep directory bytes in the shared cache, but repeat the acknowledged writes
// on each warm. Kubo can have evicted a directory since a gateway cache hit.
func (w *pathWarmer) prepare(ctx context.Context, root cid.Cid, names []string) (pathReceipt, int) {
	var ack pathReceipt
	var chain []blocks.Block
	child, status := w.paths.walk(ctx, root, names, func(c cid.Cid, b []byte) {
		block, err := blocks.NewBlockWithCid(b, c)
		if err == nil {
			chain = append(chain, block)
		}
	})
	if status != 200 {
		return ack, status
	}
	if len(chain) != len(names) || len(chain) == 0 {
		return ack, 502
	}
	for _, b := range chain {
		if err := w.store(ctx, b); err != nil {
			return pathReceipt{}, 502
		}
		ack.Directories = append(ack.Directories, b.Cid().String())
	}
	ack.Child = child.String()
	return ack, 200
}

func (w *pathWarmer) early(b blocks.Block) {
	root, names := imagePath(imageRef(b))
	if !root.Defined() || root.Equals(b.Cid()) {
		return
	}
	select {
	case w.slots <- struct{}{}:
	default:
		return
	}
	go func() {
		defer func() { <-w.slots }()
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		ack, status := w.prepare(ctx, root, names)
		if status == 200 {
			child, e := cid.Decode(ack.Child)
			if e == nil && !child.Equals(b.Cid()) {
				w.launch(child)
			}
		}
		writeLog.Info("unixfs_early", "root", root.String(), "depth", len(names), "resolve_status", status)
	}()
}
func (w *pathWarmer) ServeHTTP(out http.ResponseWriter, r *http.Request) {
	var req struct{ API, Ref string }
	if json.NewDecoder(http.MaxBytesReader(out, r.Body, 8192)).Decode(&req) != nil || req.API != w.api {
		http.Error(out, "invalid request", 400)
		return
	}
	c, names := imagePath(req.Ref)
	if !c.Defined() {
		http.Error(out, "invalid image path", 400)
		return
	}
	select {
	case w.slots <- struct{}{}:
		defer func() { <-w.slots }()
	default:
		http.Error(out, "busy", 503)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	ack, status := w.prepare(ctx, c, names)
	if status != 200 {
		http.Error(out, http.StatusText(status), status)
		return
	}
	out.Header().Set("Content-Type", "application/json")
	json.NewEncoder(out).Encode(ack)
}

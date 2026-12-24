package engine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	"github.com/ipfs/go-cid"

	"ipfs-accelerator/internal/retrieval"
)

type dirCall struct {
	data   []byte
	done   chan struct{}
	links  map[string]cid.Cid
	status int
}
type pathReader struct {
	mu    sync.Mutex
	cache map[cid.Cid]*dirCall
	slots chan struct{}
	load  func(context.Context, cid.Cid) ([]byte, error)
}

func newPaths(n *retrieval.Network, g *gatewayReader) *pathReader {
	p := &pathReader{cache: make(map[cid.Cid]*dirCall), slots: make(chan struct{}, 8)}
	p.load = func(ctx context.Context, c cid.Cid) ([]byte, error) {
		// A local gateway can resolve directories outside the direct peer set.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		ch := make(chan []byte, 2)
		go func() {
			r, err := n.Block(ctx, c)
			if err != nil {
				ch <- nil
				return
			}
			ch <- r.Block.RawData()
		}()
		go func() {
			if g == nil {
				ch <- nil
				return
			}
			req, e := http.NewRequestWithContext(ctx, "GET", g.base+"/ipfs/"+c.String()+"?format=raw", nil)
			if e != nil {
				ch <- nil
				return
			}
			req.Header.Set("Accept", "application/vnd.ipld.raw")
			res, e := g.client.Do(req)
			if e != nil {
				ch <- nil
				return
			}
			defer res.Body.Close()
			if res.StatusCode != 200 {
				ch <- nil
				return
			}
			b, e := io.ReadAll(io.LimitReader(res.Body, 131073))
			if e != nil {
				ch <- nil
				return
			}
			ch <- b
		}()
		for range 2 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case b := <-ch:
				if validDirBlock(c, b) {
					return b, nil
				}
			}
		}
		return nil, errors.New("directory unavailable")
	}
	return p
}
func validDirBlock(c cid.Cid, b []byte) bool {
	if len(b) == 0 || len(b) > 131072 || c.Type() != cid.DagProtobuf || !supported(c) {
		return false
	}
	got, e := c.Prefix().Sum(b)
	return e == nil && got.Equals(c)
}
func parseDir(c cid.Cid, b []byte) (map[string]cid.Cid, int) {
	if !validDirBlock(c, b) {
		return nil, 502
	}
	nd, e := dag.DecodeProtobuf(b)
	if e != nil {
		return nil, 502
	}
	fs, e := unixfs.FSNodeFromBytes(nd.Data())
	if e != nil || fs.Type() != unixfs.TDirectory {
		return nil, 404
	}
	if len(nd.Links()) > 512 {
		return nil, 413
	}
	links := map[string]cid.Cid{}
	for _, l := range nd.Links() {
		if _, ok := links[l.Name]; ok {
			return nil, 502
		}
		links[l.Name] = l.Cid
	}
	return links, 200
}
func (p *pathReader) resolve(ctx context.Context, c cid.Cid, names []string) (cid.Cid, int) {
	return p.walk(ctx, c, names, nil)
}
func (p *pathReader) walk(ctx context.Context, c cid.Cid, names []string, visit func(cid.Cid, []byte)) (cid.Cid, int) {
	for _, name := range names {
		if c.Type() != cid.DagProtobuf || !supported(c) {
			return cid.Undef, 404
		}
		p.mu.Lock()
		j := p.cache[c]
		if j == nil {
			if len(p.cache) >= 128 {
				for k, entry := range p.cache {
					select {
					case <-entry.done:
						delete(p.cache, k)
					default:
					}
					if len(p.cache) < 128 {
						break
					}
				}
			}
			select {
			case p.slots <- struct{}{}:
			default:
				p.mu.Unlock()
				return cid.Undef, 503
			}
			j = &dirCall{done: make(chan struct{})}
			p.cache[c] = j
			go p.read(c, j)
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return cid.Undef, 504
		case <-j.done:
		}
		if j.status != 200 {
			return cid.Undef, j.status
		}
		child, ok := j.links[name]
		if !ok || !supported(child) {
			return cid.Undef, 404
		}
		if visit != nil {
			visit(c, j.data)
		}
		c = child
	}
	return c, 200
}
func (p *pathReader) read(c cid.Cid, j *dirCall) {
	defer func() { <-p.slots }()
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	b, e := p.load(ctx, c)
	if e == nil {
		j.links, j.status = parseDir(c, b)
		if j.status == 200 {
			j.data = b
		}
	} else if ctx.Err() != nil {
		j.status = 504
	} else {
		j.status = 502
	}
	p.mu.Lock()
	if j.status != 200 {
		delete(p.cache, c)
	}
	close(j.done)
	p.mu.Unlock()
}
func safeSegments(key string) ([]string, bool) {
	if len(key) > 1152 || !utf8.ValidString(key) {
		return nil, false
	}
	parts := strings.Split(key, "/")
	if len(parts) > 5 || len(parts[0]) > 128 {
		return nil, false
	}
	for _, s := range parts {
		if s == "" || s == "." || s == ".." || len(s) > 255 || strings.ContainsAny(s, "\\%") || strings.IndexFunc(s, unicode.IsControl) >= 0 {
			return nil, false
		}
	}
	return parts, true
}

// sidecar reads bounded JSON lines from the trusted fetcher. No network listener.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	car "github.com/ipld/go-car/v2"
)

const maxBytes = 4 << 20

type job struct {
	ID, CID string
	Car     []byte
}

// Validate the entire CAR before the first RPC. Reject unrelated or missing blocks.
func ordered(j job) ([]blocks.Block, error) {
	root, e := cid.Decode(j.CID)
	if e != nil {
		return nil, e
	}
	if len(j.Car) > maxBytes+65536 {
		return nil, errors.New("CAR size")
	}
	br, e := car.NewBlockReader(bytes.NewReader(j.Car), car.MaxAllowedSectionSize(maxBytes+128))
	if e != nil {
		return nil, e
	}
	if br.Version != 1 || len(br.Roots) != 1 || !root.Equals(br.Roots[0]) {
		return nil, errors.New("unexpected root or version")
	}
	found := map[cid.Cid]blocks.Block{}
	total := 0
	for {
		b, e := br.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return nil, e
		}
		c := b.Cid()
		p := c.Prefix()
		total += len(b.RawData())
		if found[c] != nil || len(found) >= 64 || total > maxBytes || p.MhType != 0x12 || p.MhLength != 32 || (c.Type() != cid.Raw && c.Type() != cid.DagProtobuf) {
			return nil, errors.New("invalid block set")
		}
		found[c] = b
	}
	var out []blocks.Block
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
		b := found[c]
		if c.Type() == cid.DagProtobuf {
			n, e := dag.DecodeProtobuf(b.RawData())
			if e != nil {
				return e
			}
			f, e := unixfs.FSNodeFromBytes(n.Data())
			if e != nil {
				return e
			}
			if (f.Type() != unixfs.TFile && f.Type() != unixfs.TRaw) || f.FileSize() > maxBytes || len(n.Links()) > 64 {
				return errors.New("unsupported UnixFS")
			}
			for _, l := range n.Links() {
				if e = walk(l.Cid, depth+1); e != nil {
					return e
				}
			}
		}
		out = append(out, b)
		return nil
	}
	if e = walk(root, 0); e != nil {
		return nil, e
	}
	if len(out) != len(found) {
		return nil, errors.New("unrelated blocks")
	}
	return out, nil
}

func put(ctx context.Context, cl *http.Client, b blocks.Block) error {
	c := b.Cid()
	codec := "cid-codec=raw"
	if c.Version() == 0 {
		codec = "format=v0"
	} else if c.Type() == cid.DagProtobuf {
		codec = "cid-codec=dag-pb"
	}
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	part, e := w.CreateFormFile("file", "block")
	if e != nil {
		return e
	}
	if _, e = part.Write(b.RawData()); e != nil {
		return e
	}
	if e = w.Close(); e != nil {
		return e
	}
	req, e := http.NewRequestWithContext(ctx, "POST", "http://localhost/api/v0/block/put?pin=false&encoding=json&mhtype=sha2-256&"+codec, &buf)
	if e != nil {
		return e
	}
	req.Header.Set("Content-Type", w.FormDataContentType())
	res, e := cl.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	data, e := io.ReadAll(io.LimitReader(res.Body, 4097))
	if e != nil {
		return e
	}
	var ack struct {
		Key  string
		Size int
	}
	if res.StatusCode != 200 || len(data) > 4096 || res.Trailer.Get("X-Stream-Error") != "" || json.Unmarshal(data, &ack) != nil || ack.Size != len(b.RawData()) {
		return fmt.Errorf("bad block ack, status %d", res.StatusCode)
	}
	got, e := cid.Decode(ack.Key)
	if e != nil || !got.Equals(c) {
		return errors.New("CID mismatch")
	}
	return nil
}

func main() {
	socket := "/tmp/lab-put.sock"
	if len(os.Args) == 2 && os.Args[1] == "native" {
		socket = "lab-put.sock"
	}
	cl := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 4, IdleConnTimeout: 20 * time.Second, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	s := bufio.NewScanner(os.Stdin)
	s.Buffer(nil, 6<<20)
	enc := json.NewEncoder(os.Stdout)
	slots := make(chan struct{}, 4)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for s.Scan() {
		var j job
		if json.Unmarshal(s.Bytes(), &j) != nil {
			fmt.Fprintln(os.Stderr, "invalid frame")
			os.Exit(2)
		}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			bs, e := ordered(j)
			t := time.Now()
			n := 0
			if e == nil {
				for _, b := range bs {
					if e = put(ctx, cl, b); e != nil {
						break
					}
					n++
				}
			}
			out := map[string]any{"id": j.ID, "start": start.UnixMilli(), "end": time.Now().UnixMilli(), "rpc_ms": float64(time.Since(t).Microseconds()) / 1000, "written": n}
			if e != nil {
				out["error"] = e.Error()
			}
			mu.Lock()
			defer mu.Unlock()
			if enc.Encode(out) != nil {
				os.Exit(1)
			}
		})
	}
	wg.Wait()
	if s.Err() != nil {
		fmt.Fprintln(os.Stderr, s.Err())
		os.Exit(2)
	}
}

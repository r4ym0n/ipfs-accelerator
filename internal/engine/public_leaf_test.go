//go:build r188

package engine

import (
	"context"
	"crypto/sha256"
	"fmt"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"io"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestPublicLeaf(t *testing.T) {
	c := cid.MustParse("bafybeidmlb4nfpadsaubcg45iyy4okio35mxiqqpw7qumvjqfmqgceae6q")
	f := newFallback()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	load := func(id cid.Cid) blocks.Block {
		req, e := http.NewRequestWithContext(ctx, "GET", "https://ipfs.filebase.io/ipfs/"+id.String()+"?format=raw", nil)
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Accept", "application/vnd.ipld.raw")
		req.Header.Set("User-Agent", "ipfs-accelerator-lab/0.3")
		res, e := f.client.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatal(res.StatusCode)
		}
		b, e := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
		if e != nil || len(b) > maxBytes {
			t.Fatal("invalid body")
		}
		got, e := id.Prefix().Sum(b)
		if e != nil || !got.Equals(id) {
			t.Fatal("digest")
		}
		block, e := blocks.NewBlockWithCid(b, id)
		if e != nil {
			t.Fatal(e)
		}
		return block
	}
	root := load(c)
	nd, e := dag.DecodeProtobuf(root.RawData())
	if e != nil || len(nd.Links()) != 2 {
		t.Fatal("unexpected topology")
	}
	flight := new(flight)
	flight.noteBlock(root)
	flight.noteBlock(load(nd.Links()[0].Cid))
	target, bs := flight.lastLeaf(c)
	if !target.Defined() {
		t.Fatal("no leaf")
	}
	start := time.Now()
	data, reason := f.get(ctx, target)
	file := assembleLeaf(c, target, bs, data)
	t.Logf("leaf %d B, full %d B, %d ms, result %s", len(data), len(file), time.Since(start).Milliseconds(), reason)
	if len(file) != 263950 || fmt.Sprintf("%x", sha256.Sum256(file)) != os.Getenv("R188_EXPECTED") {
		t.Fatal("file mismatch")
	}
}

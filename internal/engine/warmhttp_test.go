package engine

import (
	"bytes"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	blocks "github.com/ipfs/go-block-format"
	"io"
	"net/http"
	"testing"
)

func TestWarmFlatVerifiedOnly(t *testing.T) {
	root, h := fixtureDAG(t, []byte("ab"), []byte("cd"), []byte("cd"))
	f := new(flight)
	f.noteBlock(dag.NewRawNode([]byte("unrelated")))
	f.noteBlock(root)
	f.noteBlock(h.nodes[root.Links()[0].Cid])
	fb := newFallback()
	data := "abcdaa"
	fb.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString(data))}, nil
	})
	writes := 0
	emit := func(b blocks.Block) error {
		writes++
		if string(b.RawData()) != "cd" {
			t.Fatal("wrong leaf")
		}
		return nil
	}
	if _, err := f.recoverFlat(t.Context(), fb, root.Cid(), 6, emit); err == nil || writes != 0 {
		t.Fatal("tampered file accepted")
	}
	data = "abcdcd"
	bs, err := f.recoverFlat(t.Context(), fb, root.Cid(), 6, emit)
	if err != nil || writes != 1 || len(bs) != 3 {
		t.Fatal(err, writes, len(bs))
	}
	if body, err := fileBytes(root.Cid(), bs); err != nil || string(body) != data {
		t.Fatal("bad reconstruction")
	}
}

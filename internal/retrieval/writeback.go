package retrieval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// PutBlock writes one already verified block to the local Kubo node and
// verifies Kubo's acknowledgement before reporting success.
func PutBlock(ctx context.Context, cl *http.Client, base string, b blocks.Block) error {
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
	req, e := http.NewRequestWithContext(ctx, "POST", base+"/api/v0/block/put?pin=false&encoding=json&mhtype=sha2-256&"+codec, &buf)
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

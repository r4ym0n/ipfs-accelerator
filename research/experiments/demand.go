package main

import (
	"bytes"
	"context"
	"encoding/json"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"
)

var demandClient = &http.Client{Timeout: 15 * time.Millisecond, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "unix", "acc.sock")
}}}

type localReader interface {
	Get(context.Context, cid.Cid) (blocks.Block, error)
}

func complete(ctx context.Context, store localReader, c cid.Cid, seen map[cid.Cid]bool, depth int) bool {
	if seen[c] {
		return true
	}
	if depth > 8 || len(seen) >= 64 {
		return false
	}
	seen[c] = true
	b, e := store.Get(ctx, c)
	if e != nil {
		return false
	}
	if c.Type() == cid.Raw {
		return true
	}
	nd, e := dag.DecodeProtobuf(b.RawData())
	if e != nil || len(nd.Links()) > 64 {
		return false
	}
	for _, l := range nd.Links() {
		if !complete(ctx, store, l.Cid, seen, depth+1) {
			return false
		}
	}
	return true
}

// Diagnostic hook only on the isolated P0 gateway. Never wait for download.
func demand(w http.ResponseWriter, r *http.Request, c cid.Cid, hot bool, store localReader) {
	if r.Method != "GET" || r.URL.Path != "/ipfs/"+c.String() {
		return
	}
	wd, e := os.Getwd()
	if e != nil {
		return
	}
	hot = hot && (c.Type() == cid.Raw || complete(r.Context(), store, c, map[cid.Cid]bool{}, 0))
	body, _ := json.Marshal(map[string]any{"cid": c.String(), "api": "unix://" + wd + "/lab-put.sock", "limit": 4 << 20, "hot": hot})
	req, _ := http.NewRequestWithContext(r.Context(), "POST", "http://localhost/v1/demand", bytes.NewReader(body))
	res, e := demandClient.Do(req)
	w.Header().Set("X-Lab-Flight", "unavailable")
	if e != nil {
		return
	}
	defer res.Body.Close()
	var x struct {
		State   string
		Age     int64 `json:"age_ms"`
		Written int64
	}
	if res.StatusCode == 200 && json.NewDecoder(res.Body).Decode(&x) == nil {
		w.Header().Set("X-Lab-Flight", x.State)
		w.Header().Set("X-Lab-Age", strconv.FormatInt(x.Age, 10))
		w.Header().Set("X-Lab-Written", strconv.FormatInt(x.Written, 10))
	}
}

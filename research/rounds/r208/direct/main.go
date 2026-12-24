// Exercise verified direct Bitswap without Kubo winning the gateway race.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"ipfs-accelerator/internal/retrieval"
	"os"
	"strings"
	"time"
)

func flat(c cid.Cid, bs []blocks.Block) ([]byte, error) {
	m := map[cid.Cid][]byte{}
	for _, b := range bs {
		m[b.Cid()] = b.RawData()
	}
	nd, e := dag.DecodeProtobuf(m[c])
	if e != nil {
		return nil, e
	}
	fs, e := unixfs.FSNodeFromBytes(nd.Data())
	if e != nil {
		return nil, e
	}
	if fs.Type() != unixfs.TFile || len(fs.BlockSizes()) != len(nd.Links()) || fs.FileSize() > 8<<20 {
		return nil, fmt.Errorf("layout")
	}
	out := append([]byte(nil), fs.Data()...)
	for i, l := range nd.Links() {
		data, ok := m[l.Cid]
		if !ok || l.Cid.Type() != cid.Raw || uint64(len(data)) != fs.BlockSizes()[i] || len(out)+len(data) > 8<<20 {
			return nil, fmt.Errorf("leaf")
		}
		out = append(out, data...)
	}
	if uint64(len(out)) != fs.FileSize() {
		return nil, fmt.Errorf("size")
	}
	return out, nil
}
func main() {
	data, e := os.ReadFile("research/rounds/r208/cases.txt")
	if e != nil {
		panic(e)
	}
	peers, e := os.ReadFile("research/rounds/r177/targets.txt")
	if e != nil {
		panic(e)
	}
	n, e := retrieval.Open(strings.Fields(string(peers))[:2])
	if e != nil {
		panic(e)
	}
	defer n.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.MaintainPeers(ctx)
	time.Sleep(8 * time.Second)
	for i, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		x := strings.Fields(line)
		if x[0] != "F" {
			continue
		}
		c, e := cid.Decode(x[1])
		if e != nil {
			panic(e)
		}
		for j := 0; j < 2; j++ {
			mode := fmt.Sprint((i + j) % 2)
			os.Setenv("ENABLE_DAG_BATCH", mode)
			start := time.Now()
			r, stop := context.WithTimeout(ctx, 6*time.Second)
			var stamps []int64
			bs, p, err := n.Fetch(r, c, 8<<20, func(b blocks.Block) error { stamps = append(stamps, time.Since(start).Milliseconds()); return nil })
			stop()
			row := map[string]any{"i": i + 1, "c": c.String(), "batch": mode, "stamps": stamps, "peer": p}
			if err == nil {
				var body []byte
				body, err = flat(c, bs)
				if err == nil {
					row["sha"] = fmt.Sprintf("%x", sha256.Sum256(body))
					row["size"] = len(body)
				}
			}
			if err != nil {
				row["error"] = err.Error()
			}
			row["ms"] = time.Since(start).Milliseconds()
			json.NewEncoder(os.Stdout).Encode(row)
		}
	}
}

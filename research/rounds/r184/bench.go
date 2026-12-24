//go:build r184

package main

import (
	"context"
	"encoding/json"
	"fmt"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"ipfs-accelerator/internal/retrieval"
	"os"
	"strings"
	"time"
)

func main() {
	ids, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	list := strings.Fields(string(ids))
	n, err := retrieval.Open([]string{os.Args[2]})
	if err != nil {
		panic(err)
	}
	defer n.Close()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	n.MaintainPeers(ctx)
	time.Sleep(6 * time.Second)
	for round := 0; round < 2; round++ {
		for j, index := range []int{47, 49, 8, 50, 48} {
			c, err := cid.Decode(list[index-1])
			if err != nil {
				panic(err)
			}
			for arm := 0; arm < 2; arm++ {
				window := (arm+j+round)%2 == 1
				fn := n.Fetch
				if window {
					fn = n.FetchWindow
				}
				t := time.Now()
				req, cancel := context.WithTimeout(ctx, 5*time.Second)
				var stamps []int64
				_, peer, e := fn(req, c, 4<<20, func(b blocks.Block) error {
					stamps = append(stamps, time.Since(t).Milliseconds())
					return nil
				})
				ms := time.Since(t).Milliseconds()
				cancel()
				row := map[string]any{"i": index, "round": round, "window": window, "ok": e == nil, "peer": peer, "ms": ms, "blocks": stamps}
				if e != nil {
					row["error"] = fmt.Sprint(e)
				}
				json.NewEncoder(os.Stdout).Encode(row)
				time.Sleep(200 * time.Millisecond)
			}
		}
	}
}

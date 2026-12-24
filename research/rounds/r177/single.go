// Measure complete verified UnixFS fetches from exactly one peer at a time per host.
package main

import (
	"context"
	"encoding/json"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"ipfs-accelerator/internal/retrieval"
	"os"
	"strings"
	"sync"
	"time"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	b, e := os.ReadFile(os.Args[1])
	must(e)
	ids := strings.Fields(string(b))
	enc := json.NewEncoder(os.Stdout)
	var lock sync.Mutex
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, a := range os.Args[2:] {
		n, e := retrieval.Open([]string{a})
		must(e)
		n.MaintainPeers(ctx)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer n.Close()
			time.Sleep(7 * time.Second)
			sem := make(chan bool, 3)
			var calls sync.WaitGroup
			for idx, s := range ids {
				c, e := cid.Decode(s)
				must(e)
				sem <- true
				calls.Add(1)
				go func() {
					defer calls.Done()
					defer func() { <-sem }()
					start := time.Now()
					q, stop := context.WithTimeout(ctx, 5*time.Second)
					defer stop()
					first := -1
					count := 0
					_, winner, err := n.Fetch(q, c, 4<<20, func(b blocks.Block) error {
						if count == 0 {
							first = int(time.Since(start).Milliseconds())
						}
						count++
						return nil
					})
					ms := time.Since(start).Milliseconds()
					out := map[string]any{"i": idx + 1, "target": a, "winner": winner, "ok": err == nil, "root": first, "blocks": count, "ms": ms}
					if err != nil {
						out["error"] = err.Error()
					}
					lock.Lock()
					enc.Encode(out)
					lock.Unlock()
				}()
				time.Sleep(120 * time.Millisecond)
			}
			calls.Wait()
		}()
	}
	wg.Wait()
}

// dhtprobe measures public Amino DHT provider coverage for a list of CIDs.
// Input: one CID per line on stdin (CIDv0/v1 string). Output: JSONL with
// cid, providers count, elapsed ms, first provider peer ids.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cid "github.com/ipfs/go-cid"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
)

type result struct {
	CID       string   `json:"cid"`
	Providers int      `json:"providers"`
	Peers     []string `json:"peers,omitempty"`
	ElapsedMs int64    `json:"elapsed_ms"`
	Err       string   `json:"err,omitempty"`
}

func main() {
	ctx := context.Background()
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		panic(err)
	}
	kad, err := dht.New(h, dht.Mode(dht.ModeClient), dht.BootstrapPeers(dht.GetDefaultBootstrapPeerAddrInfos()...))
	if err != nil {
		panic(err)
	}
	if err := kad.Bootstrap(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "bootstrap:", err)
	}
	// wait for routing table to fill a little
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.Network().Peers()) >= 8 {
			break
		}
		time.Sleep(time.Second)
	}
	fmt.Fprintln(os.Stderr, "peers:", len(h.Network().Peers()))

	type job struct{ c cid.Cid }
	jobs := make(chan job, 1024)
	out := make(chan result, 1024)
	var queried int64
	var wg sync.WaitGroup

	go func() {
		enc := json.NewEncoder(os.Stdout)
		for r := range out {
			enc.Encode(r)
		}
	}()

	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				start := time.Now()
				qctx, cancel := context.WithTimeout(ctx, 15*time.Second)
				ch := kad.FindProvidersAsync(qctx, j.c, 8)
				peers := []string{}
				for pi := range ch {
					if pi.ID != peer.ID("") {
						peers = append(peers, pi.ID.String())
					}
					if len(peers) >= 8 {
						break
					}
				}
				cancel()
				r := result{CID: j.c.String(), Providers: len(peers), Peers: peers, ElapsedMs: time.Since(start).Milliseconds()}
				if qctx.Err() != nil && len(peers) == 0 {
					r.Err = "timeout"
				}
				out <- r
				atomic.AddInt64(&queried, 1)
			}
		}()
	}

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	n := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		c, err := cid.Decode(line)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bad cid:", line, err)
			continue
		}
		jobs <- job{c: c}
		n++
	}
	close(jobs)
	wg.Wait()
	// drain
	time.Sleep(200 * time.Millisecond)
	fmt.Fprintf(os.Stderr, "queried %d input %d\n", atomic.LoadInt64(&queried), n)
}

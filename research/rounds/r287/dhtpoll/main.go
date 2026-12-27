// dhtpoll measures the delay from first passive sighting of a CID (want
// or entries scan) to the first public Amino DHT provider record, and to
// the on-chain event when correlated downstream. Input: NDJSON lines on
// stdin with at least {"mh": "<cid>"}; rows may also carry "time_ms"
// (unix milliseconds of the sighting, defaults to read time). Output:
// NDJSON {cid, sight_ms, found_ms, lag_ms, providers, peer} when a
// provider appears within the deadline, or {cid, sight_ms, timeout: true}.
package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	cid "github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/peer"
	mh "github.com/multiformats/go-multihash"
)

const (
	pollInterval = 3 * time.Second
	pollDeadline = 10 * time.Minute
	queryTimeout = 20 * time.Second
	maxTracked   = 4000
)

func hexDecode(s string) ([]byte, error) {
	return hex.DecodeString(s)
}

type row struct {
	CID       string `json:"cid"`
	SightMs   int64  `json:"sight_ms"`
	FoundMs   int64  `json:"found_ms,omitempty"`
	LagMs     int64  `json:"lag_ms,omitempty"`
	Providers int    `json:"providers,omitempty"`
	Peer      string `json:"peer,omitempty"`
	Timeout   bool   `json:"timeout,omitempty"`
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
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.Network().Peers()) >= 8 {
			break
		}
		time.Sleep(time.Second)
	}
	fmt.Fprintln(os.Stderr, "peers:", len(h.Network().Peers()))

	out := make(chan row, 4096)
	var encMu sync.Mutex
	enc := json.NewEncoder(os.Stdout)
	go func() {
		for r := range out {
			encMu.Lock()
			enc.Encode(r)
			encMu.Unlock()
		}
	}()

	seen := make(map[string]bool, maxTracked)
	var seenMu sync.Mutex
	var tracked int64

	poll := func(c cid.Cid, cs string, sightMs int64) {
		for first := true; ; first = false {
			if !first {
				time.Sleep(pollInterval)
			}
			if time.Now().UnixMilli()-sightMs > int64(pollDeadline/time.Millisecond) {
				out <- row{CID: cs, SightMs: sightMs, Timeout: true}
				return
			}
			qctx, cancel := context.WithTimeout(ctx, queryTimeout)
			ch := kad.FindProvidersAsync(qctx, c, 4)
			peers := []string{}
			for pi := range ch {
				if pi.ID != peer.ID("") {
					peers = append(peers, pi.ID.String())
				}
				if len(peers) >= 4 {
					break
				}
			}
			cancel()
			if len(peers) > 0 {
				now := time.Now().UnixMilli()
				out <- row{CID: cs, SightMs: sightMs, FoundMs: now, LagMs: now - sightMs, Providers: len(peers), Peer: peers[0]}
				return
			}
		}
	}

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1024*1024), 1024*1024)
	for sc.Scan() {
		var in struct {
			MH     string      `json:"mh"`
			CID    string      `json:"cid"`
			TimeMs json.Number `json:"time_ms"`
		}
		if err := json.Unmarshal(sc.Bytes(), &in); err != nil {
			continue
		}
		cs := in.MH
		if cs == "" {
			cs = in.CID
		}
		if cs == "" {
			continue
		}
		var c cid.Cid
		if len(cs) == 68 && cs[:4] == "1220" {
			b, herr := hexDecode(cs)
			if herr != nil {
				continue
			}
			m, herr := mh.Cast(b)
			if herr != nil {
				continue
			}
			c = cid.NewCidV1(0x55, m)
		} else {
			var derr error
			c, derr = cid.Decode(cs)
			if derr != nil {
				continue
			}
		}
		seenMu.Lock()
		if seen[cs] || len(seen) >= maxTracked {
			seenMu.Unlock()
			continue
		}
		seen[cs] = true
		seenMu.Unlock()
		sightMs := int64(0)
		if in.TimeMs != "" {
			if f, ferr := in.TimeMs.Float64(); ferr == nil {
				sightMs = int64(f)
			}
		}
		if sightMs == 0 {
			sightMs = time.Now().UnixMilli()
		}
		atomic.AddInt64(&tracked, 1)
		go poll(c, cs, sightMs)
	}
	fmt.Fprintln(os.Stderr, "stdin closed, tracked:", atomic.LoadInt64(&tracked))
	// keep polling goroutines alive until the deadline after last input
	time.Sleep(pollDeadline)
}

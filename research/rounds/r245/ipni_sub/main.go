package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/ipni/go-libipni/announce/message"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

var bootstraps = []string{
	"/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4",
	"/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
	"/dnsaddr/sv15.bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
	"/dnsaddr/am6.bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
	"/dnsaddr/ny5.bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
	"/dns4/lotus-bootstrap.ipfsforce.com/tcp/41778/p2p/12D3KooWGhufNmZHF3sv48aQeS13ng5XVJZ9E6qy2Ms4VzqeUsHk",
	"/dns4/bootstrap-0.starpool.in/tcp/12757/p2p/12D3KooWGHpBMeZbestVEWkfdnC9u7p6uFHXL1n7m1ZBqsEmiUzz",
	"/dns4/bootstrap-1.starpool.in/tcp/12757/p2p/12D3KooWQZrGH1PxSNZPum99M1zNvjNFM33d1AAu5DcvdHptuU7u",
	"/dns4/node.glif.io/tcp/1235/p2p/12D3KooWBF8cpp65hp2u9LK5mh19x67ftAam84z9LsfaquTDSBpt",
	"/dns4/bootstrap-0.ipfsmain.cn/tcp/34721/p2p/12D3KooWQnwEGNqcM2nAcPtRR9rAX8Hrg4k9kJLCHoTR5chJfz6d",
	"/dns4/bootstrap-1.ipfsmain.cn/tcp/34723/p2p/12D3KooWMKxMkD5DMpSWsW7dBddKxKT7L2GgbNuckz9otxvkvByP",
}

type row map[string]any

func emit(kind string, fields row) {
	fields["kind"] = kind
	fields["t"] = float64(time.Now().UnixNano()) / 1e9
	b, _ := json.Marshal(fields)
	fmt.Println(string(b))
}

func main() {
	seconds := 120
	if len(os.Args) > 1 {
		if n, err := strconv.Atoi(os.Args[1]); err == nil {
			seconds = n
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(seconds)*time.Second)
	defer cancel()
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		emit("fatal", row{"error": err.Error()})
		os.Exit(1)
	}
	defer h.Close()
	ps, err := pubsub.NewGossipSub(ctx, h)
	if err != nil {
		emit("fatal", row{"error": err.Error()})
		os.Exit(1)
	}
	topic, err := ps.Join("/indexer/ingest/mainnet")
	if err != nil {
		emit("fatal", row{"error": err.Error()})
		os.Exit(1)
	}
	defer topic.Close()
	sub, err := topic.Subscribe()
	if err != nil {
		emit("fatal", row{"error": err.Error()})
		os.Exit(1)
	}
	defer sub.Cancel()
	emit("start", row{"self": h.ID().String(), "seconds": seconds})
	var wg sync.WaitGroup
	for _, text := range bootstraps {
		info, err := peer.AddrInfoFromString(text)
		if err != nil {
			emit("bootstrap_error", row{"addr": text, "error": err.Error()})
			continue
		}
		wg.Add(1)
		go func(info peer.AddrInfo) {
			defer wg.Done()
			dial, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			start := time.Now()
			err := h.Connect(dial, info)
			emit("bootstrap", row{"peer": info.ID.String(), "ok": err == nil, "ms": time.Since(start).Milliseconds(), "error": fmt.Sprint(err)})
		}(*info)
	}
	wg.Wait()
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				emit("topic_peers", row{"count": len(ps.ListPeers("/indexer/ingest/mainnet")), "peers": len(h.Network().Peers())})
			}
		}
	}()
	seen := map[string]bool{}
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			emit("end", row{"error": err.Error(), "announcements": len(seen)})
			return
		}
		var ann message.Message
		if err := ann.UnmarshalCBOR(bytes.NewReader(msg.Data)); err != nil {
			emit("decode_error", row{"from": msg.ReceivedFrom.String(), "error": err.Error(), "bytes": len(msg.Data)})
			continue
		}
		key := ann.Cid.String()
		first := !seen[key]
		seen[key] = true
		addrs, addrErr := ann.GetAddrs()
		texts := make([]string, 0, len(addrs))
		for _, a := range addrs {
			texts = append(texts, a.String())
		}
		fields := row{"cid": key, "from": msg.ReceivedFrom.String(), "orig_peer": ann.OrigPeer, "addrs": texts, "extra_len": len(ann.ExtraData), "first": first}
		if addrErr != nil {
			fields["addr_error"] = addrErr.Error()
		}
		emit("announce", fields)
	}
}

package main

import (
	"context"
	"fmt"
	"github.com/ipfs/go-cid"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"sync"
	"time"
)

func discover(h host.Host, args []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	d, e := dht.New(ctx, h, dht.Mode(dht.ModeClient), dht.BootstrapPeers(dht.GetDefaultBootstrapPeerAddrInfos()...))
	if e != nil {
		panic(e)
	}
	defer d.Close()
	if e = d.Bootstrap(ctx); e != nil {
		panic(e)
	}
	time.Sleep(12 * time.Second)
	fmt.Println("routing_table", d.RoutingTable().Size())
	if d.RoutingTable().Size() == 0 {
		return
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	for _, arg := range args {
		sem <- struct{}{}
		wg.Add(1)
		go func(arg string) {
			defer func() { <-sem; wg.Done() }()
			c, e := cid.Decode(arg)
			if e != nil {
				panic(e)
			}
			q, done := context.WithTimeout(ctx, 15*time.Second)
			defer done()
			start := time.Now()
			n := 0
			for p := range d.FindProvidersAsync(q, c, 20) {
				n++
				fmt.Println(arg, p.ID, time.Since(start).Milliseconds(), p.Addrs)
			}
			fmt.Println(arg, "done", n, time.Since(start).Milliseconds(), q.Err())
		}(arg)
	}
	wg.Wait()
}

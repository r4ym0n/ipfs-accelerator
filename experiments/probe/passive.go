package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"github.com/ipfs/boxo/bitswap/client"
	"github.com/ipfs/boxo/bitswap/network/bsnet"
	"github.com/ipfs/boxo/blockstore"
	"github.com/ipfs/go-cid"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"os"
	"strings"
	"sync"
	"time"
)

func passive(h host.Host) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d, e := dht.New(ctx, h, dht.Mode(dht.ModeClient), dht.BootstrapPeers(dht.GetDefaultBootstrapPeerAddrInfos()...))
	if e != nil {
		panic(e)
	}
	defer d.Close()
	if e = d.Bootstrap(ctx); e != nil {
		panic(e)
	}
	net := bsnet.NewFromIpfsHost(h)
	store := blockstore.NewBlockstore(dssync.MutexWrap(ds.NewMapDatastore()))
	bs := client.New(ctx, net, d, store)
	net.Start(bs)
	defer net.Stop()
	defer bs.Close()
	for n := 0; n < 16 && d.RoutingTable().Size() < 4; n++ {
		time.Sleep(time.Second)
	}
	fmt.Println("routing", d.RoutingTable().Size())
	r := bufio.NewScanner(os.Stdin)
	var wg sync.WaitGroup
	for r.Scan() {
		parts := strings.Fields(r.Text())
		if len(parts) != 2 {
			continue
		}
		wg.Add(1)
		go func(id, arg string) {
			defer wg.Done()
			c, e := cid.Decode(arg)
			if e != nil {
				fmt.Println(id, "invalid")
				return
			}
			q, done := context.WithTimeout(ctx, 10*time.Second)
			defer done()
			b, e := bs.GetBlock(q, c)
			if e != nil {
				fmt.Println(id, "unavailable")
				return
			}
			fmt.Println(id, base64.StdEncoding.EncodeToString(b.RawData()))
		}(parts[0], parts[1])
	}
	wg.Wait()
}

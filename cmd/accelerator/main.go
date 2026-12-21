package main

import (
	"context"
	"errors"
	"flag"
	"ipfs-accelerator/internal/engine"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const targets = "/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4,/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ"

func main() {
	path := flag.String("socket", "", "private unix socket (required)")
	api := flag.String("kubo", "", "local Kubo RPC (required)")
	peers := flag.String("peers", targets, "comma separated Bitswap multiaddrs")
	flag.Parse()
	if *path == "" || *api == "" {
		log.Fatal("specify -socket and -kubo")
	}
	n, e := engine.Open(strings.Split(*peers, ","))
	if e != nil {
		log.Fatal(e)
	}
	defer n.Close()
	h, e := engine.Handler(n, *api)
	if e != nil {
		log.Fatal(e)
	}
	syscall.Umask(0077)
	l, e := net.Listen("unix", *path)
	if e != nil {
		log.Fatal(e)
	}
	defer l.Close()
	if e = os.Chmod(*path, 0600); e != nil {
		log.Fatal(e)
	}
	srv := http.Server{Handler: h, ReadTimeout: 3 * time.Second, WriteTimeout: 8 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 8192}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	targets, err := seeds(os.Getenv("IPFS_BOOTSTRAP_PEERS"))
	if err != nil {
		log.Fatal(err)
	}
	if len(targets) > 0 {
		if !strings.HasPrefix(*api, "http://") {
			log.Fatal("bootstrap requires loopback HTTP RPC")
		}
		go bootstrap(ctx, *api, targets, os.Getenv("IPFS_BOOTSTRAP_PERSIST") == "1")
	}
	go func() { <-ctx.Done(); srv.Close() }()
	if e = srv.Serve(l); e != nil && !errors.Is(e, http.ErrServerClosed) {
		log.Fatal(e)
	}
}

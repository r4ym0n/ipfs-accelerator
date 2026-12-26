package main

import (
	"context"
	"errors"
	"flag"
	"ipfs-accelerator/internal/engine"
	"ipfs-accelerator/internal/retrieval"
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
	gateway := flag.String("gateway", "", "local Kubo Gateway URL")
	port := flag.Int("gateway-port", 0, "optional IPv4 port for IPFS reads")
	peers := flag.String("peers", configuredPeers(), "comma separated Bitswap multiaddrs")
	flag.Parse()
	if *path == "" || *api == "" {
		log.Fatal("specify -socket and -kubo")
	}
	var observe []string
	if spec := strings.TrimSpace(os.Getenv("ACCELERATOR_OBSERVE_PEERS")); spec != "" {
		observe = strings.Split(spec, ",")
	}
	var dynamic []string
	if spec := strings.TrimSpace(os.Getenv("ACCELERATOR_DYNAMIC_PEERS")); spec != "" {
		dynamic = strings.Split(spec, ",")
	}
	n, e := retrieval.OpenObserved(strings.Split(*peers, ","), observe, dynamic)
	if e != nil {
		log.Fatal(e)
	}
	defer n.Close()
	if (*port == 0) != (*gateway == "") || *port < 0 || *port > 65535 || (*port != 0 && *port < 1024) {
		log.Fatal("invalid gateway options")
	}
	h, reads, e := engine.Handlers(n, *api, *gateway)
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
	if reads != nil {
		bind, ok := os.LookupEnv("GATEWAY_BIND")
		if !ok {
			bind = "127.0.0.1"
		}
		if bind != "127.0.0.1" && bind != "0.0.0.0" {
			log.Fatal("GATEWAY_BIND must be 127.0.0.1 or 0.0.0.0")
		}
		gl, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP(bind), Port: *port})
		if err != nil {
			log.Fatal(err)
		}
		gs := &http.Server{Handler: reads, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192}
		go func() { <-ctx.Done(); gs.Close() }()
		go func() {
			if err := gs.Serve(gl); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatal(err)
			}
		}()
	}
	n.MaintainPeers(ctx)
	go func() { <-ctx.Done(); srv.Close() }()
	if e = srv.Serve(l); e != nil && !errors.Is(e, http.ErrServerClosed) {
		log.Fatal(e)
	}
}

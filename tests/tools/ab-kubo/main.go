// Embedded Kubo gateway. Isolated benchmarks only. Restrict RPC to loopback.
package main

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"github.com/ipfs/boxo/keystore"

	leveldb "github.com/ipfs/go-ds-leveldb"
	"github.com/ipfs/kubo/commands"
	"github.com/ipfs/kubo/config"
	"github.com/ipfs/kubo/core"
	"github.com/ipfs/kubo/core/corehttp"
	"github.com/ipfs/kubo/core/node/libp2p"
	"github.com/ipfs/kubo/repo"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"
)

func must(e error) {
	if e != nil {
		log.Fatal(e)
	}
}

func loopbackListen(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		log.Fatal(err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		log.Fatal("lab listeners must use a loopback IP")
	}
	return addr
}

func main() {
	syscall.Umask(0077)
	raw, err := exec.Command("openssl", "genrsa", "-traditional", "2048").Output()
	must(err)
	p, _ := pem.Decode(raw)
	if p == nil {
		log.Fatal("missing ephemeral identity")
	}
	key, err := crypto.UnmarshalRsaPrivateKey(p.Bytes)
	must(err)
	id, err := peer.IDFromPrivateKey(key)
	must(err)
	must(os.WriteFile("peer-id", []byte(id.String()), 0600))
	data, err := crypto.MarshalPrivateKey(key)
	must(err)
	cfg, err := config.InitWithIdentity(config.Identity{PeerID: id.String(), PrivKey: base64.StdEncoding.EncodeToString(data)})
	must(err)
	cfg.Provide.Enabled = config.False
	cfg.Discovery.MDNS.Enabled = false
	cfg.Addresses.Swarm = []string{"/ip4/127.0.0.1/tcp/0"}

	disk, err := leveldb.NewDatastore("blocks", nil)
	must(err)
	r := &repo.Mock{C: *cfg, D: disk, K: keystore.NewMemKeystore()}
	bind, socket := "127.0.0.1:30880", "127.0.0.1:30501"
	if len(os.Args) == 2 && os.Args[1] == "control" {
		bind, socket = "127.0.0.1:30881", "127.0.0.1:30502"
	}
	if addr := os.Getenv("LAB_GATEWAY_LISTEN"); addr != "" {
		bind = loopbackListen(addr)
	}
	if addr := os.Getenv("LAB_RPC_LISTEN"); addr != "" {
		socket = loopbackListen(addr)
	}
	n, err := core.NewNode(context.Background(), &core.BuildCfg{Online: true, Repo: r, Routing: libp2p.DHTClientOption})
	must(err)
	defer n.Close()
	go func() {
		time.Sleep(2 * time.Second)
		log.Printf("before direct peers=%d", len(n.PeerHost.Network().Peers()))
		for _, addr := range []string{"/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4", "/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ"} {
			go func() {
				a, e := peer.AddrInfoFromString(addr)
				if e != nil {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				err := n.PeerHost.Connect(ctx, *a)
				log.Printf("peer=%s connected=%t", a.ID, err == nil)
			}()
		}
		for {
			time.Sleep(6 * time.Second)
			log.Printf("peers=%d", len(n.PeerHost.Network().Peers()))
		}
	}()
	l, err := net.Listen("tcp", bind)
	must(err)
	// Never serve the full command handler on a listener.
	commandCtx := commands.Context{ReqLog: &commands.ReqLog{}, ConstructNode: func() (*core.IpfsNode, error) { return n, nil }}
	_, err = commandCtx.GetAPI()
	must(err)
	rpc, err := corehttp.MakeHandler(n, l, corehttp.CommandsOption(commandCtx))
	must(err)
	sock, err := net.Listen("tcp", socket)
	must(err)

	mux := http.NewServeMux()
	readOps := []string{"id", "block/stat", "stats/bw", "stats/bitswap"}
	for _, op := range readOps {
		mux.Handle("POST /api/v0/"+op, http.MaxBytesHandler(rpc, 12<<20))
	}
	if len(os.Args) == 1 {
		writeOps := []string{"block/put"}
		// Disposable local integration fixture only. Keep the control arm read-only.
		if os.Getenv("LAB_PREHEAT_RPC") == "1" {
			writeOps = append(writeOps, "pin/add", "pin/ls", "dag/import", "add", "cat", "block/get")
		}
		for _, op := range writeOps {
			mux.Handle("POST /api/v0/"+op, http.MaxBytesHandler(rpc, 12<<20))
		}
	}
	srv := &http.Server{Handler: mux, ReadTimeout: 10 * time.Second, WriteTimeout: 70 * time.Second, IdleTimeout: 30 * time.Second}
	defer srv.Close()
	go func() {
		if e := srv.Serve(sock); e != nil && e != http.ErrServerClosed {
			panic(e)
		}
	}()
	h, err := corehttp.MakeHandler(n, l, corehttp.GatewayOption("/ipfs"))
	must(err)

	gateway := &http.Server{Handler: h, ReadHeaderTimeout: 4 * time.Second, WriteTimeout: 18 * time.Second, IdleTimeout: 30 * time.Second}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	go func() {
		if err := gateway.Serve(l); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdown, done := context.WithTimeout(context.Background(), 4*time.Second)
	defer done()
	gateway.Shutdown(shutdown)
}

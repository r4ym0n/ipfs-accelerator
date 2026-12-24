// Embedded Kubo gateway. Only the private Unix listener accepts RPC.
package main

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"github.com/ipfs/boxo/keystore"
	"github.com/ipfs/go-cid"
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
	data, err := crypto.MarshalPrivateKey(key)
	must(err)
	cfg, err := config.InitWithIdentity(config.Identity{PeerID: id.String(), PrivKey: base64.StdEncoding.EncodeToString(data)})
	must(err)
	cfg.Provide.Enabled = config.False
	cfg.Discovery.MDNS.Enabled = false
	cfg.Addresses.Swarm = []string{"/ip4/127.0.0.1/tcp/0"}

	disk, err := leveldb.NewDatastore("/data/blocks", nil)
	must(err)
	r := &repo.Mock{C: *cfg, D: disk, K: keystore.NewMemKeystore()}
	bind, socket := ":8080", "/run/acc/kubo.sock"
	n, err := core.NewNode(context.Background(), &core.BuildCfg{Online: true, Repo: r, Routing: libp2p.DHTClientOption})
	must(err)
	defer n.Close()
	l, err := net.Listen("tcp", bind)
	must(err)
	// Never serve the full command handler on a listener.
	commandCtx := commands.Context{ReqLog: &commands.ReqLog{}, ConstructNode: func() (*core.IpfsNode, error) { return n, nil }}
	_, err = commandCtx.GetAPI()
	must(err)
	rpc, err := corehttp.MakeHandler(n, l, corehttp.CommandsOption(commandCtx))
	must(err)
	sock, err := net.Listen("unix", socket)
	must(err)
	must(os.Chmod(socket, 0600))
	mux := http.NewServeMux()
	for _, op := range []string{"id", "pin/add", "pin/ls", "block/stat", "block/put", "dag/import", "add"} {
		mux.Handle("POST /api/v0/"+op, http.MaxBytesHandler(rpc, 12<<20))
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

	ready := make(chan struct{}, 64)
	ingress := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "read only", 405)
			return
		}
		if r.URL.RawQuery != "" || len(r.URL.Path) > 140 || len(r.URL.Path) <= 6 || r.URL.Path[:6] != "/ipfs/" {
			http.NotFound(w, r)
			return
		}
		root := r.URL.Path[6:]
		c, e := cid.Decode(root)
		if e != nil || (c.Type() != cid.Raw && c.Type() != cid.DagProtobuf) {
			http.NotFound(w, r)
			return
		}
		select {
		case ready <- struct{}{}:
			defer func() { <-ready }()
		default:
			http.Error(w, "busy", 503)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		if hot, e := n.Blockstore.Has(ctx, c); e == nil {
			demand(w, r, c, hot, n.Blockstore)
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
		h.ServeHTTP(w, r)
	})
	gateway := &http.Server{Handler: ingress, ReadHeaderTimeout: 4 * time.Second, WriteTimeout: 18 * time.Second, IdleTimeout: 30 * time.Second}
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

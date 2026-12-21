// labkubo starts one embedded Kubo variant for isolated race experiments.
// It exposes only a loopback read-only gateway and a small health endpoint.
package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/ipfs/boxo/keystore"
	"github.com/ipfs/go-cid"
	leveldb "github.com/ipfs/go-ds-leveldb"
	"github.com/ipfs/kubo/config"
	"github.com/ipfs/kubo/core"
	"github.com/ipfs/kubo/core/corehttp"
	"github.com/ipfs/kubo/core/node/libp2p"
	"github.com/ipfs/kubo/repo"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

const defaultPeers = "/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4,/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ,/dns4/bitswap.filebase.io/tcp/443/wss/p2p/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH"

func parsePeers(spec string) ([]peer.AddrInfo, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, nil
	}
	byID := map[peer.ID]*peer.AddrInfo{}
	var order []peer.ID
	for _, part := range strings.Split(spec, ",") {
		a, err := peer.AddrInfoFromString(strings.TrimSpace(part))
		if err != nil || len(a.Addrs) == 0 {
			return nil, fmt.Errorf("invalid peer multiaddr %q", part)
		}
		x := byID[a.ID]
		if x == nil {
			x = &peer.AddrInfo{ID: a.ID}
			byID[a.ID] = x
			order = append(order, a.ID)
		}
		x.Addrs = append(x.Addrs, a.Addrs...)
	}
	out := make([]peer.AddrInfo, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out, nil
}

func identity() (config.Identity, error) {
	key, _, err := crypto.GenerateKeyPairWithReader(crypto.RSA, 2048, rand.Reader)
	if err != nil {
		return config.Identity{}, err
	}
	id, err := peer.IDFromPrivateKey(key)
	if err != nil {
		return config.Identity{}, err
	}
	data, err := crypto.MarshalPrivateKey(key)
	if err != nil {
		return config.Identity{}, err
	}
	return config.Identity{PeerID: id.String(), PrivKey: base64.StdEncoding.EncodeToString(data)}, nil
}

func configFor(variant, peerSpec string) (*config.Config, libp2p.RoutingOption, error) {
	id, err := identity()
	if err != nil {
		return nil, nil, err
	}
	cfg, err := config.InitWithIdentity(id)
	if err != nil {
		return nil, nil, err
	}
	cfg.Provide.Enabled = config.False
	cfg.Discovery.MDNS.Enabled = false
	cfg.Swarm.DisableNatPortMap = true
	cfg.Swarm.RelayClient.Enabled = config.False
	cfg.Swarm.RelayService.Enabled = config.False
	cfg.AutoTLS.Enabled = config.False
	cfg.Addresses.Swarm = []string{"/ip4/127.0.0.1/tcp/0", "/ip4/127.0.0.1/udp/0/quic-v1"}
	cfg.Addresses.API = nil
	cfg.Addresses.Gateway = nil

	peers, err := parsePeers(peerSpec)
	if err != nil {
		return nil, nil, err
	}
	var routing libp2p.RoutingOption
	switch variant {
	case "default":
		routing = libp2p.ConstructDefaultRouting(cfg, libp2p.DHTOption)
	case "dht":
		cfg.Routing.AcceleratedDHTClient = config.True
		routing = libp2p.DHTClientOption
	case "wide":
		if len(peers) == 0 {
			return nil, nil, errors.New("wide requires -peers")
		}
		cfg.Peering.Peers = peers
		cfg.Swarm.ConnMgr.LowWater = config.NewOptionalInteger(96)
		cfg.Swarm.ConnMgr.HighWater = config.NewOptionalInteger(256)
		routing = libp2p.ConstructDefaultRouting(cfg, libp2p.DHTOption)
	case "direct":
		if len(peers) == 0 {
			return nil, nil, errors.New("direct requires -peers")
		}
		cfg.Peering.Peers = peers
		cfg.Bootstrap = nil
		cfg.Routing.DelegatedRouters = nil
		cfg.Ipns.DelegatedPublishers = nil
		routing = libp2p.NilRouterOption
	default:
		return nil, nil, errors.New("variant must be default, dht, wide, or direct")
	}
	return cfg, routing, nil
}

func validObjectPath(path string) bool {
	if !strings.HasPrefix(path, "/ipfs/") || len(path) > 140 {
		return false
	}
	c, err := cid.Decode(strings.TrimPrefix(path, "/ipfs/"))
	return err == nil && (c.Type() == cid.Raw || c.Type() == cid.DagProtobuf)
}

func main() {
	gateway := flag.String("gateway", "", "loopback gateway listen host:port (required)")
	repoDir := flag.String("repo", "", "isolated repository directory (required)")
	variant := flag.String("variant", "default", "default, dht, wide, or direct")
	peerSpec := flag.String("peers", "", "comma separated peering multiaddrs; empty uses built-in experiment set for wide/direct")
	flag.Parse()
	if *gateway == "" || *repoDir == "" {
		log.Fatal("specify -gateway and -repo")
	}
	host, port, err := net.SplitHostPort(*gateway)
	if err != nil || (host != "127.0.0.1" && host != "localhost" && host != "::1") || port == "" {
		log.Fatal("gateway must be loopback host:port")
	}
	if *peerSpec == "" && (*variant == "wide" || *variant == "direct") {
		*peerSpec = defaultPeers
	}
	cfg, routing, err := configFor(*variant, *peerSpec)
	if err != nil {
		log.Fatal(err)
	}
	if err = os.MkdirAll(*repoDir, 0700); err != nil {
		log.Fatal(err)
	}
	disk, err := leveldb.NewDatastore(filepath.Join(*repoDir, "blocks"), nil)
	if err != nil {
		log.Fatal(err)
	}
	r := &repo.Mock{C: *cfg, D: disk, K: keystore.NewMemKeystore()}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	n, err := core.NewNode(ctx, &core.BuildCfg{Online: true, Repo: r, Routing: routing, ShutdownTimeout: 4 * time.Second})
	if err != nil {
		log.Fatal(err)
	}
	defer n.Close()

	l, err := net.Listen("tcp", *gateway)
	if err != nil {
		log.Fatal(err)
	}
	gw, err := corehttp.MakeHandler(n, l, corehttp.GatewayOption("/ipfs"))
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/lab/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		row := map[string]any{
			"id": n.PeerHost.ID().String(), "variant": *variant,
			"configured_peers": len(cfg.Peering.Peers), "connected_peers": len(n.PeerHost.Network().Peers()),
		}
		if n.Reporter != nil {
			total := n.Reporter.GetBandwidthTotals()
			bitswap12 := n.Reporter.GetBandwidthForProtocol("/ipfs/bitswap/1.2.0")
			bitswap11 := n.Reporter.GetBandwidthForProtocol("/ipfs/bitswap/1.1.0")
			row["bandwidth"] = map[string]any{
				"total_in": total.TotalIn, "total_out": total.TotalOut,
				"bitswap_in":  bitswap12.TotalIn + bitswap11.TotalIn,
				"bitswap_out": bitswap12.TotalOut + bitswap11.TotalOut,
			}
		}
		_ = json.NewEncoder(w).Encode(row)
	})
	mux.Handle("/ipfs/", http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			http.Error(w, "read only", 405)
			return
		}
		if !validObjectPath(req.URL.Path) {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
		gw.ServeHTTP(w, req)
	}))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	log.Printf("labkubo variant=%s id=%s gateway=%s configured_peers=%d", *variant, n.PeerHost.ID(), *gateway, len(cfg.Peering.Peers))
	if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

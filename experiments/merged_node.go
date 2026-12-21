// Isolated nodes. In disk mode B also accepts block/put over a private socket.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ipfs/boxo/files"
	"github.com/ipfs/boxo/keystore"
	"github.com/ipfs/boxo/path"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	leveldb "github.com/ipfs/go-ds-leveldb"
	"github.com/ipfs/kubo/commands"
	"github.com/ipfs/kubo/config"
	"github.com/ipfs/kubo/core"
	"github.com/ipfs/kubo/core/coreapi"
	"github.com/ipfs/kubo/core/corehttp"
	"github.com/ipfs/kubo/core/coreiface/options"
	"github.com/ipfs/kubo/core/node/libp2p"
	"github.com/ipfs/kubo/repo"
	car "github.com/ipld/go-car/v2"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

type request struct {
	ID, CID, Op string
	At          int64
	Car         []byte
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	p, _ := pem.Decode([]byte(os.Getenv("LAB_RSA")))
	os.Unsetenv("LAB_RSA")
	if p == nil {
		panic("missing identity")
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
	r := &repo.Mock{C: *cfg, D: dssync.MutexWrap(ds.NewMapDatastore()), K: keystore.NewMemKeystore()}
	role := ""
	if len(os.Args) == 2 {
		role = os.Args[1]
	}
	db, socket, bind := "/lab-blocks", "/tmp/lab-put.sock", "127.0.0.1:8080"
	if role == "native-a" || role == "native-b" {
		db, socket, bind = role+"-blocks", "lab-put.sock", "127.0.0.1:0"
	}
	if role == "disk-a" || role == "disk-b" || role == "native-a" || role == "native-b" {
		disk, err := leveldb.NewDatastore(db, nil)
		must(err)
		defer disk.Close()
		r.D = disk
	}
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
	if role == "disk-b" || role == "native-b" {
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
	}
	h, err := corehttp.MakeHandler(n, l, corehttp.GatewayOption("/ipfs"))
	must(err)
	// Measure local root presence at HTTP ingress without a preceding RPC.
	wd, _ := os.Getwd()
	p0 := os.Getenv("LAB_P0") == "1" && (strings.HasSuffix(wd, "/merged") || strings.HasSuffix(wd, "/demand"))
	ingress := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p0 || os.Getenv("LAB_ROOT_HEADER") == "1" {
			root, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/ipfs/"), "/")
			if c, e := cid.Decode(root); e == nil {
				if hot, e := n.Blockstore.Has(r.Context(), c); e == nil {
					w.Header().Set("X-Lab-Root-Hot", strconv.FormatBool(hot))
					if p0 {
						demand(w, r, c, hot, n.Blockstore)
					}
				}
			}
		}
		h.ServeHTTP(w, r)
	})
	go func() { must(http.Serve(l, ingress)) }()
	peers := func() int { return len(n.PeerHost.Network().Peers()) }
	for i := 0; i < 150 && peers() < 4; i++ {
		time.Sleep(100 * time.Millisecond)
	}
	enc := json.NewEncoder(os.Stdout)
	must(enc.Encode(map[string]any{"kind": "ready", "peers": peers(), "gateway": l.Addr().String()}))
	s := bufio.NewScanner(os.Stdin)
	s.Buffer(nil, 8<<20)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for s.Scan() {
		var q request
		must(json.Unmarshal(s.Bytes(), &q))
		wg.Go(func() {
			time.Sleep(time.Until(time.UnixMilli(q.At)))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			out := map[string]any{"id": q.ID, "peers": peers()}
			err := run(ctx, n, q, out, rpc, l.Addr().String())
			if err != nil {
				out["error"] = err.Error()
			}
			out["end"] = time.Now().UnixMilli()
			mu.Lock()
			defer mu.Unlock()
			must(enc.Encode(out))
		})
	}
	must(s.Err())
	wg.Wait()
}

func run(ctx context.Context, n *core.IpfsNode, q request, out map[string]any, rpc http.Handler, addr string) error {
	c, e := cid.Decode(q.CID)
	if e != nil {
		return e
	}
	hot, e := n.Blockstore.Has(ctx, c)
	if e != nil {
		return e
	}
	out["hot"] = hot
	t := time.Now()
	out["start"] = t.UnixMilli()
	if q.Op == "put" || q.Op == "car" || q.Op == "import" {
		br, e := car.NewBlockReader(bytes.NewReader(q.Car))
		if e != nil {
			return e
		}
		if len(br.Roots) != 1 || !br.Roots[0].Equals(c) {
			return fmt.Errorf("wrong root")
		}
		var all []blocks.Block
		found := false
		for {
			b, e := br.Next()
			if e == io.EOF {
				break
			}
			if e != nil {
				return e
			}
			if len(all) >= 64 {
				return fmt.Errorf("too many blocks")
			}
			found = found || b.Cid().Equals(c)
			all = append(all, b)
		}
		if !found {
			return fmt.Errorf("missing root")
		}
		if q.Op == "import" {
			return post(ctx, rpc, q.Car, cid.Undef)
		}
		if q.Op == "put" {
			// Emit descendants before the root to minimize partial hits.
			for _, root := range []bool{false, true} {
				for _, b := range all {
					if b.Cid().Equals(c) != root {
						continue
					}
					if e := post(ctx, rpc, b.RawData(), b.Cid()); e != nil {
						return e
					}
				}
			}
			return nil
		}
		return n.Blocks.AddBlocks(ctx, all)
	}
	if q.Op == "audit" {
		api, e := coreapi.NewCoreAPI(n, options.Api.Offline(true), options.Api.FetchBlocks(false))
		if e != nil {
			return e
		}
		node, e := api.Unixfs().Get(ctx, path.FromCid(c))
		if e != nil {
			return e
		}
		defer node.Close()
		file, ok := node.(files.File)
		if !ok {
			return fmt.Errorf("not file")
		}
		hash := sha256.New()
		size, e := io.Copy(hash, io.LimitReader(file, (4<<20)+1))
		if e != nil {
			return e
		}
		if size > 4<<20 {
			return fmt.Errorf("size")
		}
		out["size"] = size
		out["sha"] = fmt.Sprintf("%x", hash.Sum(nil))
		return nil
	}
	if q.Op != "get" {
		return fmt.Errorf("bad op")
	}
	req, e := http.NewRequestWithContext(ctx, "GET", "http://"+addr+"/ipfs/"+c.String(), nil)
	if e != nil {
		return e
	}
	res, e := http.DefaultClient.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	out["status"] = res.StatusCode
	out["mime"] = res.Header.Get("Content-Type")
	var first [1]byte
	if _, e = io.ReadFull(res.Body, first[:]); e != nil {
		return e
	}
	out["first"] = float64(time.Since(t).Microseconds()) / 1e3
	hash := sha256.New()
	hash.Write(first[:])
	size, e := io.Copy(hash, io.LimitReader(res.Body, 4<<20))
	if e != nil {
		return e
	}
	if size >= 4<<20 || res.StatusCode != 200 {
		return fmt.Errorf("size/status")
	}
	out["ms"] = float64(time.Since(t).Microseconds()) / 1e3
	out["size"] = size + 1
	out["sha"] = fmt.Sprintf("%x", hash.Sum(nil))
	return nil
}

// Run the ordinary multipart RPC path in-process, without opening an API port.
func post(ctx context.Context, h http.Handler, data []byte, expected cid.Cid) error {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	part, e := w.CreateFormFile("file", "logo.car")
	if e != nil {
		return e
	}
	if _, e = part.Write(data); e != nil {
		return e
	}
	if e = w.Close(); e != nil {
		return e
	}
	url := "/api/v0/dag/import?pin-roots=false&stats=true&fast-provide-root=false&fast-provide-dag=false&encoding=json"
	if expected.Defined() {
		codec := "cid-codec=raw"
		if expected.Version() == 0 {
			codec = "format=v0"
		} else if expected.Type() == cid.DagProtobuf {
			codec = "cid-codec=dag-pb"
		} else if expected.Type() != cid.Raw {
			return fmt.Errorf("codec")
		}
		url = "/api/v0/block/put?pin=false&encoding=json&mhtype=sha2-256&" + codec
	}
	req := httptest.NewRequestWithContext(ctx, "POST", url, &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if expected.Defined() {
		var stat struct {
			Key  string
			Size int
		}
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &stat) != nil || stat.Size != len(data) || rec.Result().Trailer.Get("X-Stream-Error") != "" {
			return fmt.Errorf("block put %d %.180s", rec.Code, rec.Body.String())
		}
		got, err := cid.Decode(stat.Key)
		if err != nil || !got.Equals(expected) {
			return fmt.Errorf("returned CID mismatch")
		}
		return nil
	}
	var result struct{ Stats struct{ BlockCount int } }
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &result) != nil || result.Stats.BlockCount == 0 || rec.Result().Trailer.Get("X-Stream-Error") != "" {
		return fmt.Errorf("dag import %d %.180s", rec.Code, rec.Body.String())
	}
	return nil
}

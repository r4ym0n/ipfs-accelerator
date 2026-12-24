package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

const loopProto = "/relay-lab/gateway/1.0.0"

// Optional lab variant. Keep the most recent roots across GC for up to 30s,
// with a hard retained CAR budget. Existing binaries and default mode unchanged.
var protect = "off"
var gcBytes = "20971520"

type recentRoot struct {
	cid  string
	at   time.Time
	size int
}
type gateway struct {
	recent   []recentRoot
	db       sync.Mutex
	control  sync.Mutex
	expected string
	used     int
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name, ok := strings.CutPrefix(r.URL.Path, "/ipfs/")
	c, e := cid.Decode(name)
	if !ok || e != nil || c.String() != name || r.Method != "GET" {
		http.NotFound(w, r)
		return
	}
	g.db.Lock()
	defer g.db.Unlock()
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ipfs", "--offline", "cat", name)
	out, e := cmd.StdoutPipe()
	if e != nil || cmd.Start() != nil {
		w.WriteHeader(500)
		return
	}
	data, e := io.ReadAll(io.LimitReader(out, maxCar+1))
	out.Close()
	if cmd.Wait() != nil || e != nil || len(data) > maxCar {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(data)
}
func (g *gateway) verify(root, digest string) bool {
	cl := http.Client{Timeout: 5 * time.Second}
	res, e := cl.Get("http://127.0.0.1:8080/ipfs/" + root)
	if e != nil {
		return false
	}
	defer res.Body.Close()
	h := sha256.New()
	n, e := io.Copy(h, res.Body)
	return e == nil && res.StatusCode == 200 && n > 0 && hex.EncodeToString(h.Sum(nil)) == digest
}
func (g *gateway) importCar(ctx context.Context, car []byte, root cid.Cid) string {
	g.db.Lock()
	defer g.db.Unlock()
	rb := root.Bytes()
	hdr := append([]byte("\xa2eroots\x81\xd8\x2a\x58"), byte(len(rb)+1), 0)
	hdr = append(hdr, rb...)
	hdr = append(hdr, []byte("gversion\x01")...)
	if !bytes.HasPrefix(car, append([]byte{byte(len(hdr))}, hdr...)) {
		return "root"
	}
	limit, err := strconv.Atoi(gcBytes)
	if err != nil || limit < 1 {
		return "limit"
	}
	if g.used+len(car) > limit {
		var names []string
		for _, item := range g.recent {
			if time.Since(item.at) < 30*time.Second {
				names = append(names, item.cid)
			}
		}
		if len(names) > 0 {
			if exec.CommandContext(ctx, "ipfs", append([]string{"--offline", "pin", "add"}, names...)...).Run() != nil {
				return "protect"
			}
			defer func() {
				q, done := context.WithTimeout(context.Background(), 3*time.Second)
				defer done()
				if exec.CommandContext(q, "ipfs", append([]string{"--offline", "pin", "rm"}, names...)...).Run() != nil {
					fmt.Fprintln(os.Stderr, "temporary pin cleanup failed")
				}
			}()
		}
		if exec.CommandContext(ctx, "ipfs", "--offline", "repo", "gc").Run() != nil {
			return "gc"
		}
		g.used = 0
	}
	g.used += len(car)
	cmd := exec.CommandContext(ctx, "ipfs", "--offline", "dag", "import", "--pin-roots=false")
	cmd.Stdin = bytes.NewReader(car)
	if cmd.Run() != nil {
		return "import"
	}
	if protect == "on" {
		recent := []recentRoot{{root.String(), time.Now(), len(car)}}
		size := len(car)
		for _, old := range g.recent {
			if old.cid == root.String() || time.Since(old.at) >= 30*time.Second {
				continue
			}
			if size+old.size > 8<<20 || len(recent) >= 128 {
				break
			}
			recent = append(recent, old)
			size += old.size
		}
		g.recent = recent
	}
	return "ok"
}
func (g *gateway) receive(s network.Stream, allowed peer.ID) {
	defer s.Close()
	s.SetDeadline(time.Now().Add(12 * time.Second))
	if s.Conn().RemotePeer() != allowed {
		return
	}
	b, e := io.ReadAll(io.LimitReader(s, maxCar+513))
	if e != nil {
		return
	}
	hdr, car, ok := bytes.Cut(b, []byte("\n"))
	if !ok || len(car) > maxCar || len(hdr) > 256 {
		return
	}
	g.control.Lock()
	defer g.control.Unlock()
	if string(hdr) != g.expected || g.expected == "" {
		fmt.Fprintln(s, "unexpected")
		return
	}
	g.expected = ""
	fields := strings.Fields(string(hdr))
	if len(fields) != 2 {
		return
	}
	root, e := cid.Decode(fields[0])
	if e != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := g.importCar(ctx, car, root)
	if result == "ok" && !g.verify(fields[0], fields[1]) {
		result = "http"
	}
	fmt.Fprintln(s, result)
}
func loopNode(h host.Host, rx bool) {
	fmt.Println(h.ID())
	r := bufio.NewReader(os.Stdin)
	if rx {
		g := new(gateway)
		allowed, e := peer.Decode(line(r))
		if e != nil {
			panic(e)
		}
		listener, e := net.Listen("tcp", "127.0.0.1:8080")
		if e != nil {
			panic(e)
		}
		srv := http.Server{Handler: g, ReadHeaderTimeout: 2 * time.Second}
		go srv.Serve(listener)
		defer srv.Close()
		h.SetStreamHandler(loopProto, func(s network.Stream) { g.receive(s, allowed) })
		if e = h.Network().Listen(ma.StringCast("/ip4/0.0.0.0/tcp/4005")); e != nil {
			panic(e)
		}
		for _, a := range h.Addrs() {
			if ip, e := a.ValueForProtocol(ma.P_IP4); e == nil && ip != "127.0.0.1" {
				fmt.Printf("%s/p2p/%s\n", a, h.ID())
				break
			}
		}
		for {
			ln, e := r.ReadString('\n')
			if e != nil {
				return
			}
			g.control.Lock()
			g.expected = strings.TrimSpace(ln)
			g.control.Unlock()
			fmt.Println("ready")
		}
	}
	target, e := peer.AddrInfoFromString(line(r))
	if e != nil {
		panic(e)
	}
	for {
		ln, e := r.ReadString('\n')
		if e != nil {
			return
		}
		n, e := strconv.Atoi(strings.TrimSpace(ln))
		if e != nil || n < 1 || n > maxCar+512 {
			return
		}
		b := make([]byte, n)
		if _, e = io.ReadFull(r, b); e != nil {
			return
		}
		fmt.Println(sendFrame(h, target, b))
	}
}
func sendFrame(h host.Host, target *peer.AddrInfo, data []byte) string {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if h.Connect(ctx, *target) != nil {
		return "connect"
	}
	s, e := h.NewStream(ctx, target.ID, loopProto)
	if e != nil {
		return "stream"
	}
	defer s.Close()
	s.SetDeadline(time.Now().Add(12 * time.Second))
	if _, e = s.Write(data); e != nil {
		return "write"
	}
	s.CloseWrite()
	result, e := bufio.NewReader(s).ReadString('\n')
	if e != nil {
		return "ack"
	}
	return strings.TrimSpace(result)
}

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
	"os"
	"os/exec"
	"time"
)

const pushProtocol = "/relay-lab/car/1.0.0"
const maxCar = 4 << 20

func line(r *bufio.Reader) string {
	s, e := r.ReadString('\n')
	if e != nil || len(s) > 512 {
		panic("control")
	}
	return s[:len(s)-1]
}
func acceptCar(ctx context.Context, stream network.Stream, root cid.Cid, digest string) string {
	car, e := io.ReadAll(io.LimitReader(stream, maxCar+1))
	if e != nil || len(car) > maxCar {
		return "limit"
	}
	rb := root.Bytes()
	hdr := append([]byte("\xa2eroots\x81\xd8\x2a\x58"), byte(len(rb)+1), 0)
	hdr = append(hdr, rb...)
	hdr = append(hdr, []byte("gversion\x01")...)
	if !bytes.HasPrefix(car, append([]byte{byte(len(hdr))}, hdr...)) {
		return "root"
	}
	cmd := exec.CommandContext(ctx, "sh", "/offline.sh", "recv", root.String())
	cmd.Stdin = bytes.NewReader(car)
	out, e := cmd.StdoutPipe()
	if e != nil || cmd.Start() != nil {
		return "start"
	}
	hash := sha256.New()
	n, e := io.Copy(hash, io.LimitReader(out, maxCar+1))
	out.Close()
	if cmd.Wait() != nil || e != nil || n > maxCar || n == 0 {
		return "import"
	}
	if hex.EncodeToString(hash.Sum(nil)) != digest {
		return "content"
	}
	return "ok"
}
func push(h host.Host, rx bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := bufio.NewReader(os.Stdin)
	fmt.Println(h.ID())
	if rx {
		allowed, e := peer.Decode(line(r))
		if e != nil {
			panic(e)
		}
		root, e := cid.Decode(line(r))
		if e != nil {
			panic(e)
		}
		digest := line(r)
		done := make(chan string, 1)
		h.SetStreamHandler(pushProtocol, func(s network.Stream) {
			defer s.Close()
			s.SetDeadline(time.Now().Add(12 * time.Second))
			result := "peer"
			if s.Conn().RemotePeer() == allowed {
				fmt.Fprintln(s, "ready")
				result = acceptCar(ctx, s, root, digest)
			}
			fmt.Fprintln(s, result)
			s.CloseWrite()
			// Keep host alive until client reads the response and disconnects.
			until := time.Now().Add(3 * time.Second)
			for !s.Conn().IsClosed() && time.Now().Before(until) {
				time.Sleep(time.Millisecond * 5)
			}
			select {
			case done <- result:
			default:
			}
		})
		if e = h.Network().Listen(ma.StringCast("/ip4/0.0.0.0/tcp/4005")); e != nil {
			panic(e)
		}
		for _, a := range h.Addrs() {
			if ip, e := a.ValueForProtocol(ma.P_IP4); e == nil && ip != "127.0.0.1" {
				fmt.Printf("%s/p2p/%s\n", a, h.ID())
				break
			}
		}
		select {
		case result := <-done:
			fmt.Println(result)
		case <-ctx.Done():
			fmt.Println("deadline")
		}
		return
	}
	target, e := peer.AddrInfoFromString(line(r))
	if e != nil {
		panic(e)
	}
	if e = h.Connect(ctx, *target); e != nil {
		panic(e)
	}
	s, e := h.NewStream(ctx, target.ID, pushProtocol)
	if e != nil {
		panic(e)
	}
	defer s.Close()
	s.SetDeadline(time.Now().Add(12 * time.Second))
	remote := bufio.NewReader(s)
	if auth := line(remote); auth != "ready" {
		fmt.Println(s.Conn().ConnState().Security, auth)
		return
	}
	if _, e = io.Copy(s, io.LimitReader(r, maxCar+1)); e != nil {
		panic(e)
	}
	s.CloseWrite()
	fmt.Println(s.Conn().ConnState().Security, line(remote))
}

// raceproxy is an isolated experiment binary. It is not wired into the field release.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"ipfs-accelerator/internal/race"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ipfs/go-cid"
)

func parseLanes(spec string) ([]race.Lane, error) {
	var out []race.Lane
	for _, part := range strings.Split(spec, ",") {
		name, base, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("lane %q must be name=http://127.0.0.1:port", part)
		}
		out = append(out, race.Lane{Name: name, Base: base})
	}
	return out, nil
}

type server struct {
	f *race.Fetcher
}

func (s server) blob(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("cid")
	c, err := cid.Decode(key)
	if err != nil {
		http.Error(w, "CID", 400)
		return
	}
	res, err := s.f.Fetch(r.Context(), c)
	if err != nil {
		http.Error(w, err.Error(), 502)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Cache", map[bool]string{true: "hit", false: "miss"}[res.Cache])
	if res.Winner != "" {
		w.Header().Set("X-Winner-Lane", res.Winner)
	}
	w.Header().Set("X-Payload-Bytes", fmt.Sprint(res.PayloadBytes))
	_, _ = w.Write(res.Payload)
}

func (s server) stats(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.f.Stats())
}

func main() {
	listen := flag.String("listen", "127.0.0.1:18712", "loopback listen address")
	laneSpec := flag.String("lanes", "", "comma separated name=http://127.0.0.1:port Kubo gateway lanes")
	cache := flag.String("cache", "", "private cache directory")
	timeout := flag.Duration("timeout", 8*time.Second, "per object race timeout")
	maxRaces := flag.Int("max-races", 4, "maximum simultaneous object races")
	eventPath := flag.String("event-log", "", "append per-object JSONL results to this file")
	flag.Parse()
	if *laneSpec == "" || *cache == "" {
		log.Fatal("specify -lanes and -cache")
	}
	lanes, err := parseLanes(*laneSpec)
	if err != nil {
		log.Fatal(err)
	}
	var events *os.File
	if *eventPath != "" {
		events, err = os.OpenFile(*eventPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			log.Fatal(err)
		}
		defer events.Close()
	}
	f, err := race.NewFetcher(lanes, *cache, *timeout, events, *maxRaces)
	if err != nil {
		log.Fatal(err)
	}
	host, port, err := net.SplitHostPort(*listen)
	if err != nil || (host != "127.0.0.1" && host != "localhost" && host != "::1") || port == "" {
		log.Fatal("listen must be loopback host:port")
	}
	s := server{f: f}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/blob/{cid}", s.blob)
	mux.HandleFunc("GET /v1/stats", s.stats)
	writeTimeout := 12 * time.Second
	if *timeout+4*time.Second > writeTimeout {
		writeTimeout = *timeout + 4*time.Second
	}
	h := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 4 * time.Second, WriteTimeout: writeTimeout, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192}
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		_ = h.Close()
	}()
	log.Printf("raceproxy listening on %s with %d lanes", *listen, len(lanes))
	if err := h.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

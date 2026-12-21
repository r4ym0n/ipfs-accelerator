package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSeeds(t *testing.T) {
	const a = "/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt"
	for _, bad := range []string{"auto", "/p2p/" + strings.Split(a, "/p2p/")[1], a + ",", "/dnsaddr/missing-peer", "/ip4/127.0.0.1/tcp/1/p2p/bad"} {
		if _, err := seeds(bad); err == nil {
			t.Fatal("accepted invalid multiaddr")
		}
	}
	values, err := seeds(" " + a + ", " + a)
	if err != nil || len(values) != 1 || values[0].address != a {
		t.Fatal("dedup")
	}
	if empty, err := seeds(""); err != nil || len(empty) != 0 {
		t.Fatal("empty configuration")
	}
}

func TestAppendOnly(t *testing.T) {
	list := []string{"auto", "/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt"}
	adds := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Error("bad method")
		}
		switch r.URL.Path {
		case "/api/v0/bootstrap/list":
			json.NewEncoder(w).Encode(rpcResult{Peers: list})
		case "/api/v0/bootstrap/add":
			args := r.URL.Query()["arg"]
			adds++
			if len(args) != 1 || args[0] != "/dnsaddr/sv15.bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN" {
				t.Error("unexpected request")
			}
			list = append(list, args...)
			json.NewEncoder(w).Encode(rpcResult{Peers: args})
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer s.Close()
	values, _ := seeds("/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt,/dnsaddr/sv15.bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN")
	for _, want := range []int{1, 0} {
		n, err := appendSeeds(context.Background(), s.Client(), s.URL, values)
		if err != nil || n != want {
			t.Fatal(n, err)
		}
	}
	if adds != 1 || list[0] != "auto" {
		t.Fatal("original config changed")
	}
}

func TestNoWriteOnListFailure(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v0/bootstrap/list" {
			t.Error("invalid write")
		}
		http.Error(w, "denied", 403)
	}))
	defer s.Close()
	values, _ := seeds("/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt")
	_, err := appendSeeds(context.Background(), s.Client(), s.URL, values)
	if err == nil {
		t.Fatal("expected failure")
	}
}

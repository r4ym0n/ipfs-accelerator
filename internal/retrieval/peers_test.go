package retrieval

import (
	"strings"
	"testing"
)

func TestParsePeers(t *testing.T) {
	id := "/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4"
	a := "/dns4/bitswap-v3.pinata.cloud/tcp/443/wss" + id
	b := "/ip4/127.0.0.1/tcp/4001" + id
	infos, err := parsePeers([]string{a, " " + a, b})
	if err != nil || len(infos) != 1 {
		t.Fatal(infos, err)
	}
	for _, v := range infos {
		if len(v.Addrs) != 2 {
			t.Fatal(v)
		}
	}
	for _, bad := range [][]string{nil, {""}, {id}, {"/ip4/127.0.0.1/tcp/4001"}, strings.Split(strings.Repeat(a+",", 16)+a, ",")} {
		if _, err := parsePeers(bad); err == nil {
			t.Fatal("invalid list accepted")
		}
	}
}

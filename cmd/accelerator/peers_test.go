package main

import "testing"

func TestConfiguredPeers(t *testing.T) {
	for _, c := range []struct{ base, extra, want string }{{"", "", targets}, {"", " C ", targets + ",C"}, {" A ", "B", "A,B"}, {"A", "", "A"}} {
		t.Setenv("ACCELERATOR_PEERS", c.base)
		t.Setenv("ACCELERATOR_EXTRA_PEERS", c.extra)
		if got := configuredPeers(); got != c.want {
			t.Fatalf("got %s, want %s", got, c.want)
		}
	}
}

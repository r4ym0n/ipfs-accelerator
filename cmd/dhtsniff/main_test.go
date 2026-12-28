package main

import (
	"testing"

	"github.com/multiformats/go-base32"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multihash"
)

func TestProvKeyToParts(t *testing.T) {
	mh, err := multihash.Sum([]byte("test content"), multihash.SHA2_256, -1)
	if err != nil {
		t.Fatal(err)
	}
	_, pub, err := crypto.GenerateEd25519Key(nil)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := peer.IDFromPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	key := "/providers/" + base32.RawStdEncoding.EncodeToString(mh) + "/" + base32.RawStdEncoding.EncodeToString([]byte(pid))
	mhb, provider, ok := provKeyToParts(key)
	if !ok {
		t.Fatal("parse failed")
	}
	if string(mhb) != string([]byte(mh)) {
		t.Fatalf("multihash mismatch: %x != %x", mhb, []byte(mh))
	}
	if provider != pid.String() {
		t.Fatalf("provider mismatch: %s != %s", provider, pid.String())
	}
}

func TestProvKeyToPartsRejects(t *testing.T) {
	for _, k := range []string{
		"/other/ABC/DEF",
		"/providers/",
		"/providers/!!!/xyz",
		"",
	} {
		if _, _, ok := provKeyToParts(k); ok {
			t.Fatalf("should reject %q", k)
		}
	}
}

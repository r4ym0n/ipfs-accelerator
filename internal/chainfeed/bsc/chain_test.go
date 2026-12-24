package bsc

import (
	"testing"

	"github.com/ethereum/go-ethereum/params"
)

func TestLookupNetworkGenesisHash(t *testing.T) {
	mainnet, err := LookupNetwork("mainnet")
	if err != nil {
		t.Fatal(err)
	}
	if mainnet.Genesis.Hash() != params.BSCGenesisHash {
		t.Fatalf("mainnet genesis %x want %x", mainnet.Genesis.Hash(), params.BSCGenesisHash)
	}
	chapel, err := LookupNetwork("chapel")
	if err != nil {
		t.Fatal(err)
	}
	if chapel.Genesis.Hash() != params.ChapelGenesisHash {
		t.Fatalf("chapel genesis %x want %x", chapel.Genesis.Hash(), params.ChapelGenesisHash)
	}
}

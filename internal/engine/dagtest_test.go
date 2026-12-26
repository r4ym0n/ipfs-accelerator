package engine

import (
	"testing"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

type fixtureNodes struct {
	nodes map[cid.Cid]blocks.Block
}

func fixtureDAG(t *testing.T, parts ...[]byte) (*dag.ProtoNode, *fixtureNodes) {
	t.Helper()
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, b := range parts {
		fs.AddBlockSize(uint64(len(b)))
	}
	encoded, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(encoded)
	fixture := &fixtureNodes{nodes: map[cid.Cid]blocks.Block{}}
	for _, b := range parts {
		node := dag.NewRawNode(b)
		if err := root.AddNodeLink("", node); err != nil {
			t.Fatal(err)
		}
		fixture.nodes[node.Cid()] = node
	}
	fixture.nodes[root.Cid()] = root
	return root, fixture
}

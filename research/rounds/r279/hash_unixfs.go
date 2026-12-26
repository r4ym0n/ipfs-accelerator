package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"

	chunker "github.com/ipfs/boxo/chunker"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	dagutils "github.com/ipfs/boxo/ipld/merkledag/dagutils"
	balanced "github.com/ipfs/boxo/ipld/unixfs/importer/balanced"
	imphelp "github.com/ipfs/boxo/ipld/unixfs/importer/helpers"
	"github.com/ipfs/go-cid"
	multihash "github.com/multiformats/go-multihash"
)

type inputRow struct {
	ID   string `json:"id"`
	CID  string `json:"cid"`
	Path string `json:"path"`
}

type outputRow struct {
	ID         string          `json:"id"`
	CID        string          `json:"cid"`
	Path       string          `json:"path"`
	Size       int             `json:"size"`
	Sha256     string          `json:"sha256"`
	Candidates map[string]bool `json:"candidates"`
	Errors     map[string]bool `json:"errors,omitempty"`
	Error      string          `json:"error,omitempty"`
}

func importCID(body []byte, version int, rawLeaves bool) (cid.Cid, error) {
	prefix, err := dag.PrefixForCidVersion(version)
	if err != nil {
		return cid.Undef, err
	}
	ds := dagutils.NewMemoryDagService()
	params := imphelp.DagBuilderParams{
		Dagserv:    ds,
		Maxlinks:   imphelp.DefaultLinksPerBlock,
		RawLeaves:  rawLeaves,
		CidBuilder: prefix,
	}
	builder, err := params.New(chunker.NewSizeSplitter(bytes.NewReader(body), chunker.DefaultBlockSize))
	if err != nil {
		return cid.Undef, err
	}
	root, err := balanced.Layout(builder)
	if err != nil {
		return cid.Undef, err
	}
	return root.Cid(), nil
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: hash_unixfs <manifest.jsonl>")
		os.Exit(2)
	}
	f, err := os.Open(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer f.Close()
	enc := json.NewEncoder(os.Stdout)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		var in inputRow
		out := outputRow{Candidates: map[string]bool{}, Errors: map[string]bool{}}
		if err := json.Unmarshal(scanner.Bytes(), &in); err != nil {
			out.Error = "manifest_json"
			enc.Encode(out)
			continue
		}
		out.ID, out.CID, out.Path = in.ID, in.CID, in.Path
		body, err := os.ReadFile(in.Path)
		if err != nil {
			out.Error = "read_file"
			enc.Encode(out)
			continue
		}
		out.Size = len(body)
		sum := sha256.Sum256(body)
		out.Sha256 = hex.EncodeToString(sum[:])
		want, err := cid.Decode(in.CID)
		if err != nil {
			out.Error = "decode_cid"
			enc.Encode(out)
			continue
		}
		if want.Type() == 0x55 {
			if decoded, err := multihash.Decode(want.Hash()); err == nil && hex.EncodeToString(decoded.Digest) == hex.EncodeToString(sum[:]) {
				out.Candidates["raw_sha256"] = true
			}
		}
		for _, combo := range []struct {
			name    string
			version int
			raw     bool
		}{
			{"unixfs_v0_pb_leaves", 0, false},
			{"unixfs_v1_pb_leaves", 1, false},
			{"unixfs_v1_raw_leaves", 1, true},
		} {
			got, err := importCID(body, combo.version, combo.raw)
			if err != nil {
				out.Errors[combo.name] = true
				continue
			}
			out.Candidates[combo.name] = got.Equals(want)
		}
		enc.Encode(out)
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

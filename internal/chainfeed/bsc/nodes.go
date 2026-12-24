package bsc

import (
	"crypto/ecdsa"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/p2p/enode"
)

// ParseNodes parses a comma-separated list of enode URLs. An entry starting
// with '@' is read as a file containing one enode per line.
func ParseNodes(spec string) ([]*enode.Node, error) {
	var urls []string
	for _, s := range strings.Split(spec, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if strings.HasPrefix(s, "@") {
			data, err := os.ReadFile(s[1:])
			if err != nil {
				return nil, err
			}
			for _, line := range strings.Split(string(data), "\n") {
				if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
					urls = append(urls, line)
				}
			}
			continue
		}
		urls = append(urls, s)
	}
	nodes := make([]*enode.Node, 0, len(urls))
	for _, u := range urls {
		n, err := enode.Parse(enode.ValidSchemes, u)
		if err != nil {
			return nil, fmt.Errorf("invalid enode %q: %w", u, err)
		}
		nodes = append(nodes, n)
	}
	return nodes, nil
}

// LoadNodeKey loads the node key at path, generating and saving one if missing.
// An empty path yields an ephemeral key.
func LoadNodeKey(path string) (*ecdsa.PrivateKey, error) {
	if path == "" {
		return crypto.GenerateKey()
	}
	key, err := crypto.LoadECDSA(path)
	if err == nil {
		return key, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if key, err = crypto.GenerateKey(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	return key, crypto.SaveECDSA(path, key)
}

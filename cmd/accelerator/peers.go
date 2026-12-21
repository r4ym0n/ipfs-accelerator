package main

import (
	"os"
	"strings"
)

func configuredPeers() string {
	base := strings.TrimSpace(os.Getenv("ACCELERATOR_PEERS"))
	if base == "" {
		base = targets
	}
	if extra := strings.TrimSpace(os.Getenv("ACCELERATOR_EXTRA_PEERS")); extra != "" {
		base += "," + extra
	}
	return base
}

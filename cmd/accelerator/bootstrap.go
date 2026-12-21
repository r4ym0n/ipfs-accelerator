package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

type seed struct {
	address string
	id      string
}

func seeds(value string) ([]seed, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var result []seed
	seen := make(map[string]bool)
	for _, part := range strings.Split(value, ",") {
		address := strings.TrimSpace(part)
		if len(address) > 512 || !strings.Contains(address, "/p2p/") {
			return nil, errors.New("expected multiaddr with peer ID")
		}
		info, err := peer.AddrInfoFromString(address)
		if err != nil || len(info.Addrs) == 0 {
			return nil, errors.New("invalid bootstrap address")
		}
		if !seen[address] {
			seen[address] = true
			result = append(result, seed{address, info.ID.String()})
		}
	}
	if len(result) > 16 {
		return nil, errors.New("at most 16 bootstrap addresses")
	}
	return result, nil
}

type rpcResult struct {
	Peers   []string
	Strings []string
}

func bootstrapRPC(ctx context.Context, client *http.Client, api, op string, args ...string) (rpcResult, error) {
	var result rpcResult
	query := url.Values{}
	for _, arg := range args {
		query.Add("arg", arg)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, api+"/api/v0/"+op+"?"+query.Encode(), nil)
	if err != nil {
		return result, errors.New("request")
	}
	res, err := client.Do(req)
	if err != nil {
		return result, errors.New("rpc_unavailable")
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return result, fmt.Errorf("rpc_status_%d", res.StatusCode)
	}
	if json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&result) != nil {
		return result, errors.New("invalid_rpc_response")
	}
	return result, nil
}

func appendSeeds(ctx context.Context, client *http.Client, api string, targets []seed) (int, error) {
	before, err := bootstrapRPC(ctx, client, api, "bootstrap/list")
	if err != nil {
		return 0, err
	}
	existing := map[string]bool{}
	for _, v := range before.Peers {
		existing[v] = true
	}
	var missing []string
	for _, s := range targets {
		if !existing[s.address] {
			missing = append(missing, s.address)
		}
	}
	if len(missing) == 0 {
		return 0, nil
	}
	if _, err = bootstrapRPC(ctx, client, api, "bootstrap/add", missing...); err != nil {
		return 0, err
	}
	after, err := bootstrapRPC(ctx, client, api, "bootstrap/list")
	if err != nil {
		return 0, err
	}
	for _, v := range missing {
		existing[v] = true
	}
	for _, v := range after.Peers {
		delete(existing, v)
	}
	if len(existing) != 0 {
		return 0, errors.New("bootstrap_readback_mismatch")
	}
	return len(missing), nil
}

// Run once after validating the loopback API. This never edits Kubo unless
// the operator explicitly requests persistence. Do not delay foreground work.
func bootstrap(ctx context.Context, api string, targets []seed, persist bool) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	client := &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{Proxy: nil}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	if persist {
		count, err := appendSeeds(ctx, client, api, targets)
		if err != nil {
			logger.Warn("bootstrap", "event", "bootstrap_persist_failed", "reason", err.Error())
		} else {
			logger.Info("bootstrap", "event", "bootstrap_persist", "added", count)
		}
	}
	for _, s := range targets {
		if ctx.Err() != nil {
			return
		}
		r, err := bootstrapRPC(ctx, client, api, "swarm/connect", s.address)
		ok := false
		for _, line := range r.Strings {
			if strings.Contains(line, s.id) && strings.Contains(line, "success") {
				ok = true
			}
		}
		if err != nil || !ok {
			reason := "connect_not_confirmed"
			if err != nil {
				reason = err.Error()
			}
			logger.Warn("bootstrap", "event", "bootstrap_connect_failed", "peer", s.id, "reason", reason)
		} else {
			logger.Info("bootstrap", "event", "bootstrap_connected", "peer", s.id)
		}
	}
}

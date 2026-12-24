package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// AdmitBSC applies the production field feed's normalization and authoritative admission rules.
func AdmitBSC(sink CandidateSink, early EarlyOfferer, feedName string, cand *Candidate) bool {
	if cand == nil || !ValidEVMAddress(cand.Token) {
		return false
	}
	token := strings.ToLower(cand.Token)
	sink.Incr("feed_events_bsc_"+feedName, 1)
	seenMS, receivedNS := NowReceived()
	meta := cand.MetadataRef != ""
	ref := cand.MetadataRef
	if ref == "" {
		ref = cand.ImageRef
	}
	cid := rootCID(ref)
	path := ""
	if cid == "" && !meta {
		path = ImagePathRef(ref)
	}
	if cid == "" && path == "" && !(cand.Source == "fourmeme" && FourMemeStaticPath(ref) != "") {
		sink.Incr("bsc_unsupported", 1)
		return false
	}
	value := ref
	if cid != "" {
		value = "ipfs://" + cid
	} else if path != "" {
		value = path
	}
	normalized := *cand
	normalized.Token = token
	normalized.Key = token
	normalized.EventKey = token
	normalized.SeenMS = seenMS
	normalized.Symbol = ""
	normalized.ReceivedNS = receivedNS
	normalized.MetadataRef = ""
	if meta {
		normalized.MetadataRef = value
	}
	if meta {
		normalized.ImageRef = ImageHint(cand.ImageRef)
	} else {
		normalized.ImageRef = value
	}
	if normalized.Source == "shrine-bnb" && !meta {
		sink.OfferImage(normalized)
		return false
	}
	accepted := sink.Emit(normalized, normalized.Source)
	if accepted && meta && cid != "" && early != nil {
		early.Offer(cid, true)
	}
	return accepted
}

func connectedBSC(sink CandidateSink, name string) {
	if sink.Sources != nil {
		sink.Sources.Connected(name)
	}
	sink.Incr(name+"_connected", 1)
	sink.Incr("feed_connections_bsc_"+name, 1)
}

func wsRPCCall(ws *wsConnection, id int, method string, params any) (any, error) {
	if err := ws.writeJSON(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}); err != nil {
		return nil, err
	}
	_ = ws.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	defer ws.conn.SetReadDeadline(time.Time{})
	for {
		var msg map[string]any
		if err := ws.readJSON(&msg); err != nil {
			return nil, err
		}
		if fmt.Sprint(msg["id"]) != strconv.Itoa(id) {
			continue
		}
		if msg["error"] != nil || msg["result"] == nil {
			return nil, errors.New("RPC rejected")
		}
		return msg["result"], nil
	}
}

func parseChainID(value any) (uint64, error) {
	text, ok := value.(string)
	if !ok {
		return 0, errors.New("chain id is not hex")
	}
	return strconv.ParseUint(strings.TrimPrefix(text, "0x"), 16, 64)
}

type BSCFlapWSSource struct {
	Name         string
	URL          string
	Sink         CandidateSink
	Early        EarlyOfferer
	StallTimeout time.Duration
}

func (s *BSCFlapWSSource) sourceName() string {
	if s.Name != "" {
		return s.Name
	}
	return "bsc-flap-ws"
}

func (s *BSCFlapWSSource) Run(ctx context.Context) {
	reconnect(ctx, s.sourceName(), s.Sink, 2*time.Second, 60*time.Second, s.Listen)
}

func (s *BSCFlapWSSource) Listen(ctx context.Context) error {
	name := s.sourceName()
	ws, err := dialWebsocket(ctx, s.URL)
	if err != nil {
		return err
	}
	defer ws.close()
	chainID, err := wsRPCCall(ws, 1, "eth_chainId", []any{})
	if err != nil {
		return err
	}
	chain, err := parseChainID(chainID)
	if err != nil || chain != 56 {
		return errors.New("wrong chain")
	}
	subscription, err := wsRPCCall(ws, 2, "eth_subscribe", []any{"logs", map[string]any{"address": FlapPortal, "topics": []string{FlapTopic0}}})
	if err != nil {
		return err
	}
	subscriptionText := fmt.Sprint(subscription)
	connectedBSC(s.Sink, name)
	go ws.pingLoop(ctx)
	stall := s.StallTimeout
	if stall <= 0 {
		stall = 120 * time.Second
	}
	readWait := min(5*time.Second, max(100*time.Millisecond, stall/2))
	lastEvent := time.Now()
	for {
		_ = ws.conn.SetReadDeadline(time.Now().Add(readWait))
		raw, err := ws.readRaw()
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				if time.Since(lastEvent) >= stall {
					return errors.New("subscription stalled")
				}
				continue
			}
			return err
		}
		var msg map[string]any
		if err := json.Unmarshal(raw, &msg); err != nil {
			return err
		}
		if msg["method"] != "eth_subscription" {
			continue
		}
		params, _ := msg["params"].(map[string]any)
		if fmt.Sprint(params["subscription"]) != subscriptionText {
			continue
		}
		lastEvent = time.Now()
		result, _ := params["result"].(map[string]any)
		AdmitBSC(s.Sink, s.Early, name, FlapLogCandidate(result))
	}
}

type ShrineBNBSource struct {
	Name  string
	URL   string
	Sink  CandidateSink
	Early EarlyOfferer
}

func (s *ShrineBNBSource) sourceName() string {
	if s.Name != "" {
		return s.Name
	}
	return "shrine-bnb"
}

func (s *ShrineBNBSource) Run(ctx context.Context) {
	reconnect(ctx, s.sourceName(), s.Sink, 2*time.Second, 60*time.Second, s.Listen)
}

func (s *ShrineBNBSource) Listen(ctx context.Context) error {
	name := s.sourceName()
	ws, err := dialWebsocket(ctx, s.URL)
	if err != nil {
		return err
	}
	defer ws.close()
	connectedBSC(s.Sink, name)
	go ws.pingLoop(ctx)
	for {
		var msg map[string]any
		if err := ws.readJSON(&msg); err != nil {
			return err
		}
		AdmitBSC(s.Sink, s.Early, name, ShrineCandidate(msg, "bsc", name, true))
	}
}

type jsonRPCResponse struct {
	Result json.RawMessage `json:"result"`
	Error  any             `json:"error"`
}

func bscRPC(ctx context.Context, endpoint, method string, params any, out any) error {
	payload, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 8 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("RPC status %d", response.StatusCode)
	}
	var decoded jsonRPCResponse
	if err := json.NewDecoder(io.LimitReader(response.Body, 8<<20)).Decode(&decoded); err != nil {
		return err
	}
	if decoded.Error != nil || len(decoded.Result) == 0 || string(decoded.Result) == "null" {
		return errors.New("RPC rejected")
	}
	return json.Unmarshal(decoded.Result, out)
}

type BSCFlapRPCSource struct {
	Name     string
	RPCURL   string
	Sink     CandidateSink
	Early    EarlyOfferer
	Lookback int
}

func (s *BSCFlapRPCSource) sourceName() string {
	if s.Name != "" {
		return s.Name
	}
	return "bsc-flap-rpc"
}

func (s *BSCFlapRPCSource) Run(ctx context.Context) {
	reconnect(ctx, s.sourceName(), s.Sink, 2*time.Second, 60*time.Second, s.Listen)
}

func parseHexUint(text string) (int64, error) {
	value, err := strconv.ParseInt(strings.TrimPrefix(text, "0x"), 16, 64)
	return value, err
}

func (s *BSCFlapRPCSource) Listen(ctx context.Context) error {
	name := s.sourceName()
	var chainHex string
	if err := bscRPC(ctx, s.RPCURL, "eth_chainId", []any{}, &chainHex); err != nil {
		return err
	}
	chain, err := parseHexUint(chainHex)
	if err != nil || chain != 56 {
		return errors.New("wrong chain")
	}
	connectedBSC(s.Sink, name)
	cursor := int64(-1)
	lookback := s.Lookback
	if lookback <= 0 {
		lookback = 20
	}
	for {
		var headHex string
		if err := bscRPC(ctx, s.RPCURL, "eth_blockNumber", []any{}, &headHex); err != nil {
			return err
		}
		head, err := parseHexUint(headHex)
		if err != nil {
			return err
		}
		low := cursor
		if low < 0 {
			low = max(int64(0), head-int64(lookback))
		}
		if low <= head {
			high := min(head, low+499)
			params := []any{map[string]any{"address": FlapPortal, "topics": []string{FlapTopic0}, "fromBlock": fmt.Sprintf("0x%x", low), "toBlock": fmt.Sprintf("0x%x", high)}}
			var rows []map[string]any
			if err := bscRPC(ctx, s.RPCURL, "eth_getLogs", params, &rows); err != nil {
				return err
			}
			for _, ev := range rows {
				AdmitBSC(s.Sink, s.Early, name, FlapLogCandidate(ev))
			}
			cursor = high + 1
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

type FourMemeSource struct {
	Name    string
	Sink    CandidateSink
	Early   EarlyOfferer
	APIBase string
}

func (s *FourMemeSource) sourceName() string {
	if s.Name != "" {
		return s.Name
	}
	return "fourmeme"
}

func (s *FourMemeSource) Run(ctx context.Context) {
	backoff := 2 * time.Second
	for {
		blocked, err := s.Poll(ctx)
		if ctx.Err() != nil || blocked {
			return
		}
		if err == nil {
			err = errors.New("disconnected")
		}
		s.Sink.Incr(s.sourceName()+"_errors", 1)
		if s.Sink.Sources != nil {
			s.Sink.Sources.Error(s.sourceName(), err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(60*time.Second, backoff*2)
	}
}

func (s *FourMemeSource) apiBase() string {
	if s.APIBase != "" {
		return strings.TrimRight(s.APIBase, "/")
	}
	return "https://four.meme/meme-api/v1"
}

// Poll returns blocked=true when the public API rate-limits or rejects us; production treats that as terminal.
func (s *FourMemeSource) Poll(ctx context.Context) (bool, error) {
	name := s.sourceName()
	started := false
	for {
		body, _ := json.Marshal(map[string]any{"type": "NEW", "listType": "NOR", "pageIndex": 1, "pageSize": 20, "status": "ALL", "sort": "DESC"})
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.apiBase()+"/public/token/search", bytes.NewReader(body))
		if err != nil {
			return false, err
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("User-Agent", "Mozilla/5.0")
		client := &http.Client{Timeout: 8 * time.Second}
		response, err := client.Do(request)
		if err != nil {
			return false, err
		}
		raw, readErr := io.ReadAll(io.LimitReader(response.Body, 2<<20))
		_ = response.Body.Close()
		if err == nil && (response.StatusCode == 401 || response.StatusCode == 403 || response.StatusCode == 429) {
			s.Sink.Incr("fourmeme_blocked", 1)
			return true, nil
		}
		if readErr != nil {
			return false, readErr
		}
		if response.StatusCode != 200 {
			return false, fmt.Errorf("four response status %d", response.StatusCode)
		}
		var data map[string]any
		if err := json.Unmarshal(raw, &data); err != nil {
			return false, err
		}
		rows := FourMemeRows(data)
		if !started {
			connectedBSC(s.Sink, name)
			started = true
		}
		for i := len(rows) - 1; i >= 0; i-- {
			cand := rows[i]
			AdmitBSC(s.Sink, s.Early, name, &cand)
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(15 * time.Second):
		}
	}
}

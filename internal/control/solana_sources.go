package control

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

type PumpPortalSource struct {
	Name  string
	URL   string
	Sink  CandidateSink
	Early EarlyOfferer
}

func (s *PumpPortalSource) sourceName() string {
	if s.Name != "" {
		return s.Name
	}
	return "pumpportal-ws"
}

func (s *PumpPortalSource) Run(ctx context.Context) {
	reconnect(ctx, s.sourceName(), s.Sink, 3*time.Second, 3*time.Second, s.Listen)
}

func (s *PumpPortalSource) Listen(ctx context.Context) error {
	name := s.sourceName()
	ws, err := dialWebsocket(ctx, s.URL)
	if err != nil {
		return err
	}
	defer ws.close()
	if err := ws.writeJSON(map[string]string{"method": "subscribeNewToken"}); err != nil {
		return err
	}
	go ws.pingLoop(ctx)
	s.Sink.Incr("feed_connected", 1)
	s.Sink.Incr("feed_connections_solana_"+name, 1)
	if s.Sink.Sources != nil {
		s.Sink.Sources.Connected(name)
	}
	for {
		raw, err := ws.readRaw()
		if err != nil {
			return err
		}
		var event map[string]any
		if err := json.Unmarshal(raw, &event); err != nil {
			s.Sink.Incr("feed_bad", 1)
			continue
		}
		seenMS, receivedNS := NowReceived()
		mint, metaCID, image, eventKey, ok := ParsePumpPortalEvent(event)
		if !ok {
			continue
		}
		s.Sink.Incr("feed_events_solana_"+name, 1)
		metadataRef := ""
		if metaCID != "" {
			metadataRef = "ipfs://" + metaCID
		}
		cand := Candidate{Source: name, Chain: "solana", Key: mint, Token: mint,
			ImageRef: image, MetadataRef: metadataRef, UpstreamGateway: PumpGateway,
			EventKey: eventKey, SeenMS: seenMS, ReceivedNS: receivedNS}
		if metaCID == "" {
			if image != "" {
				s.Sink.OfferImage(cand)
			}
			s.Sink.Incr("feed_mints", 1)
			s.Sink.Incr("feed_unsupported", 1)
			continue
		}
		if s.Early != nil {
			s.Early.Offer(metaCID, true)
		}
		s.Sink.Emit(cand, name)
	}
}

type SolanaLogsSource struct {
	Name  string
	URL   string
	Sink  CandidateSink
	Early EarlyOfferer
}

func (s *SolanaLogsSource) sourceName() string {
	if s.Name != "" {
		return s.Name
	}
	return "solana-logs-ws"
}

func (s *SolanaLogsSource) Run(ctx context.Context) {
	reconnect(ctx, s.sourceName(), s.Sink, 3*time.Second, 3*time.Second, s.Listen)
}

func subscriptionSame(a, b any) bool { return fmt.Sprint(a) == fmt.Sprint(b) }

func (s *SolanaLogsSource) Listen(ctx context.Context) error {
	name := s.sourceName()
	ws, err := dialWebsocket(ctx, s.URL)
	if err != nil {
		return err
	}
	defer ws.close()
	request := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
		"params": []any{map[string]any{"mentions": []string{PumpProgram}}, map[string]string{"commitment": "processed"}}}
	if err := ws.writeJSON(request); err != nil {
		return err
	}
	_ = ws.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	var subscription any
	for subscription == nil {
		var ack map[string]any
		if err := ws.readJSON(&ack); err != nil {
			return err
		}
		if fmt.Sprint(ack["id"]) != "1" {
			continue
		}
		result, ok := ack["result"]
		if !ok {
			return fmt.Errorf("subscription rejected")
		}
		subscription = result
	}
	_ = ws.conn.SetReadDeadline(time.Time{})
	go ws.pingLoop(ctx)
	s.Sink.Incr("feed_connected", 1)
	s.Sink.Incr("feed_connections_solana_"+name, 1)
	if s.Sink.Sources != nil {
		s.Sink.Sources.Connected(name)
	}
	for {
		var msg map[string]any
		if err := ws.readJSON(&msg); err != nil {
			return err
		}
		params, _ := msg["params"].(map[string]any)
		if len(params) == 0 || !subscriptionSame(params["subscription"], subscription) {
			continue
		}
		result, _ := params["result"].(map[string]any)
		value, _ := result["value"].(map[string]any)
		if value == nil || value["err"] != nil {
			continue
		}
		logRows, _ := value["logs"].([]any)
		lines := make([]string, 0, len(logRows))
		for _, row := range logRows {
			if line, ok := row.(string); ok {
				lines = append(lines, line)
			}
		}
		events := PumpCreateEventsFromLogs(lines)
		if len(events) == 0 {
			continue
		}
		signature := jsonString(value, "signature")
		seenMS, receivedNS := NowReceived()
		for _, event := range events {
			mint, uri := event[0], event[1]
			if s.Early != nil && uri != "" {
				s.Early.Offer(uri, true)
			}
			cand := Candidate{Source: name, Chain: "solana", Key: mint, Token: mint,
				MetadataRef: uri, UpstreamGateway: PumpGateway, EventTS: time.Now().Unix(),
				EventKey: signature + ":" + mint, SeenMS: seenMS, ReceivedNS: receivedNS}
			s.Sink.Emit(cand, name)
		}
	}
}

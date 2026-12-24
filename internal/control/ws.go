package control

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type wsConnection struct {
	conn      *websocket.Conn
	mu        sync.Mutex
	done      chan struct{}
	closeOnce sync.Once
}

func dialWebsocket(ctx context.Context, rawURL string) (*wsConnection, error) {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
		return nil, errors.New("websocket URL must be ws:// or wss://")
	}
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, rawURL, nil)
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(2 << 20)
	wrapped := &wsConnection{conn: conn, done: make(chan struct{})}
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-wrapped.done:
		}
	}()
	return wrapped, nil
}

func (w *wsConnection) writeJSON(value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn.WriteMessage(websocket.TextMessage, raw)
}

func (w *wsConnection) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.mu.Lock()
			err := w.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
			w.mu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func (w *wsConnection) readRaw() ([]byte, error) {
	_, raw, err := w.conn.ReadMessage()
	return raw, err
}

func (w *wsConnection) readJSON(out any) error {
	raw, err := w.readRaw()
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func (w *wsConnection) close() error {
	w.closeOnce.Do(func() { close(w.done) })
	return w.conn.Close()
}

func reconnect(ctx context.Context, name string, sink CandidateSink, initial, limit time.Duration, listen func(context.Context) error) {
	backoff := initial
	for {
		started := time.Now()
		err := listen(ctx)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("disconnected")
		}
		sink.Incr(name+"_errors", 1)
		if sink.Sources != nil {
			sink.Sources.Error(name, err.Error())
		}
		log.Printf("source reconnect name=%s error=%v retry_s=%s", name, err, backoff)
		if sink.Sources != nil && sink.Sources.ConnectedSince(name, started) {
			backoff = initial
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(limit, backoff*2)
	}
}

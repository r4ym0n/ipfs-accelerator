package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLayoutCIDsMatchDirectImport(t *testing.T) {
	body := bytes.Repeat([]byte("pump"), 100000)
	for name, lay := range layouts {
		want, err := importCID(body, lay.version, lay.rawLeaves)
		if err != nil {
			t.Fatalf("%s import: %v", name, err)
		}
		br := newBroker()
		mux := newMux(br, "v1-raw", 32<<20)
		srv := httptest.NewServer(mux)
		req, err := http.NewRequest("POST", srv.URL+"/v1/hint?kind=image&layout="+name, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var out struct {
			CID string `json:"cid"`
		}
		if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		srv.Close()
		if out.CID != want.String() {
			t.Fatalf("%s: handler cid %s != direct import %s", name, out.CID, want.String())
		}
	}
}

func TestEventsStreamEmitsHintRow(t *testing.T) {
	br := newBroker()
	mux := newMux(br, "v1-raw", 32<<20)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	body := bytes.Repeat([]byte("x"), 50000)
	res, err := http.Post(srv.URL+"/v1/hint?kind=metadata&layout=v1-raw", "application/octet-stream", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()

	req, err := http.NewRequest("GET", srv.URL+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	if stream.StatusCode != 200 {
		t.Fatalf("stream status %d", stream.StatusCode)
	}
	line := make(chan string, 1)
	go func() {
		s := bufio.NewScanner(stream.Body)
		for s.Scan() {
			if strings.Contains(s.Text(), `"type":"signal"`) {
				line <- s.Text()
				return
			}
		}
	}()
	select {
	case l := <-line:
		var row map[string]any
		if err := json.Unmarshal([]byte(l), &row); err != nil {
			t.Fatal(err)
		}
		if row["trust"] != "hint" || row["kind"] != "metadata" || row["source"] != "upload-hint" {
			t.Fatalf("bad row: %v", row)
		}
		if row["metadata_ref"] != "ipfs://"+row["cid"].(string) {
			t.Fatalf("metadata_ref mismatch: %v", row)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("no signal row within 4s")
	}
}

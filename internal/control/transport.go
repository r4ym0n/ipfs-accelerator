package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const controlUserAgent = "meme-image-fetchd/0.1"

type RPCTransportConfig struct {
	AcceleratorSocket string
	IPFSAPI           string
	IPFSGateway       string
	FallbackGateways  []string
}

type RPCTransport struct {
	config       RPCTransportConfig
	engine       *http.Client
	ipfs         *http.Client
	ipfsBase     string
	ipfsGateway  string
	publicClient *http.Client
}

func unixClient(socket string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}}
}

func localKuboHost(host string) bool {
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	if ip.IsLoopback() {
		return true
	}
	if os.Getenv("IPFS_ALLOW_DOCKER0") != "1" || ip.To4() == nil || !ip.IsPrivate() || ip.String() != host {
		return false
	}
	dev, err := net.InterfaceByName("docker0")
	if err != nil {
		return false
	}
	addrs, err := dev.Addrs()
	if err != nil {
		return false
	}
	for _, addr := range addrs {
		if subnet, ok := addr.(*net.IPNet); ok && subnet.IP.To4() != nil {
			return subnet.IP.Equal(ip)
		}
	}
	return false
}

func validateKuboAPI(raw string) error {
	if path, ok := strings.CutPrefix(raw, "unix://"); ok {
		if !filepath.IsAbs(path) {
			return errors.New("Kubo unix socket must be absolute")
		}
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("Kubo API must be unix:// or plain http://loopback:port")
	}
	if !localKuboHost(u.Hostname()) || u.Port() == "" {
		return errors.New("Kubo API must stay on loopback or approved docker0")
	}
	return nil
}

func NewRPCTransport(config RPCTransportConfig) (*RPCTransport, error) {
	if config.AcceleratorSocket == "" || !filepath.IsAbs(config.AcceleratorSocket) {
		return nil, errors.New("accelerator socket must be an absolute path")
	}
	if err := validateKuboAPI(config.IPFSAPI); err != nil {
		return nil, err
	}
	gateway := strings.TrimSuffix(config.IPFSGateway, "/")
	if gateway == "" {
		return nil, errors.New("missing IPFS gateway")
	}
	rt := &RPCTransport{
		config:      config,
		engine:      unixClient(config.AcceleratorSocket),
		ipfsBase:    strings.TrimSuffix(config.IPFSAPI, "/"),
		ipfsGateway: gateway,
	}
	if path, ok := strings.CutPrefix(config.IPFSAPI, "unix://"); ok {
		rt.ipfs = unixClient(path)
		rt.ipfsBase = "http://kubo"
	} else {
		rt.ipfs = &http.Client{Transport: &http.Transport{MaxConnsPerHost: 8, IdleConnTimeout: 30 * time.Second}}
	}
	rt.publicClient = &http.Client{Transport: &http.Transport{MaxConnsPerHost: 8, IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(req *http.Request, _ []*http.Request) error {
			if errText := publicURLError(req.URL.String()); errText != "" {
				return errors.New("redirect_" + errText)
			}
			return nil
		}}
	return rt, nil
}

func contextTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

func responseError(prefix string, res *http.Response, body []byte) error {
	detail := strings.TrimSpace(string(body))
	if len(detail) > 160 {
		detail = detail[:160]
	}
	if detail != "" {
		return fmt.Errorf("%s status %d: %s", prefix, res.StatusCode, detail)
	}
	return fmt.Errorf("%s status %d", prefix, res.StatusCode)
}

func (t *RPCTransport) enginePost(ctx context.Context, path string, payload any, out any, timeout time.Duration) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ctx, cancel := contextTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://accelerator"+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := t.engine.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != 200 {
		return responseError("engine "+path, res, body)
	}
	if out != nil {
		return json.Unmarshal(body, out)
	}
	return nil
}

func (t *RPCTransport) Metrics(ctx context.Context) ([]byte, error) {
	ctx, cancel := contextTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://accelerator/v1/metrics", nil)
	if err != nil {
		return nil, err
	}
	res, err := t.engine.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != 200 {
		return nil, responseError("engine metrics", res, body)
	}
	return body, nil
}

func (t *RPCTransport) Warm(ctx context.Context, request WarmRequest) (WarmReceipt, error) {
	payload := map[string]string{
		"cid":      request.CID,
		"kind":     request.Kind,
		"source":   request.Source,
		"priority": request.Priority,
	}
	if request.Upstream != "" {
		payload["upstream"] = request.Upstream
	}
	var raw struct {
		CID        string `json:"cid"`
		State      string `json:"state"`
		Origin     string `json:"origin"`
		Priority   string `json:"priority"`
		PinState   string `json:"pin_state"`
		PinPending bool   `json:"pin_pending"`
		FetchMS    int64  `json:"fetch_ms"`
		TotalMS    int64  `json:"total_ms"`
	}
	timeout := request.Timeout + 5*time.Second
	if timeout <= 5*time.Second {
		timeout = 30 * time.Second
	}
	if err := t.enginePost(ctx, "/v1/tasks", payload, &raw, timeout); err != nil {
		return WarmReceipt{}, err
	}
	return WarmReceipt{CID: raw.CID, State: raw.State, Origin: raw.Origin, Priority: raw.Priority,
		PinState: raw.PinState, PinPending: raw.PinPending, FetchMS: raw.FetchMS, TotalMS: raw.TotalMS}, nil
}

func (t *RPCTransport) Pin(ctx context.Context, cidText string, wait time.Duration) (PinReceipt, error) {
	timeoutMS := int(wait / time.Millisecond)
	if timeoutMS < 0 {
		timeoutMS = 0
	}
	if timeoutMS > 60000 {
		timeoutMS = 60000
	}
	var raw struct {
		CID        string `json:"cid"`
		State      string `json:"state"`
		PinPending bool   `json:"pin_pending"`
		Error      string `json:"error"`
	}
	err := t.enginePost(ctx, "/v1/pin", map[string]any{"cid": cidText, "timeout_ms": timeoutMS}, &raw, wait+5*time.Second)
	if err != nil {
		return PinReceipt{}, err
	}
	return PinReceipt{CID: raw.CID, State: raw.State, PinPending: raw.PinPending, Error: raw.Error}, nil
}

func (t *RPCTransport) ResolvePath(ctx context.Context, ref string) ([]string, string, error) {
	var raw struct {
		Child       string
		Directories []string
	}
	err := t.enginePost(ctx, "/v1/resolve-path", map[string]string{"api": t.config.IPFSAPI, "ref": ref}, &raw, 5*time.Second)
	if err != nil {
		return nil, "", err
	}
	if raw.Child == "" {
		return nil, "", errors.New("empty path child")
	}
	return raw.Directories, raw.Child, nil
}

func (t *RPCTransport) apiPost(ctx context.Context, path string, body []byte, contentType string, timeout time.Duration, limit int64) ([]byte, error) {
	ctx, cancel := contextTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.ipfsBase+"/api/v0/"+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := t.ipfs.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if limit <= 0 {
		limit = 1 << 20
	}
	raw, _ := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if res.StatusCode != 200 || res.Trailer.Get("X-Stream-Error") != "" {
		return nil, responseError("kubo "+strings.SplitN(path, "?", 2)[0], res, raw)
	}
	return raw, nil
}

func (t *RPCTransport) BlockSize(ctx context.Context, cidText string) (int64, error) {
	q := url.Values{"arg": {cidText}, "offline": {"true"}}
	raw, err := t.apiPost(ctx, "block/stat?"+q.Encode(), nil, "", 5*time.Second, 4096)
	if err != nil {
		return 0, err
	}
	var row struct{ Size int64 }
	if err := json.Unmarshal(raw, &row); err != nil {
		return 0, err
	}
	return row.Size, nil
}

func (t *RPCTransport) Present(ctx context.Context, cidText string) (bool, error) {
	if _, err := t.BlockSize(ctx, cidText); err != nil {
		return false, nil
	}
	c, _, ok := decodeCID(cidText)
	if ok && c.Type() == codecRaw {
		return true, nil
	}
	q := url.Values{"arg": {cidText}, "type": {"recursive"}, "offline": {"true"}}
	raw, err := t.apiPost(ctx, "pin/ls?"+q.Encode(), nil, "", 2*time.Second, 1<<20)
	if err != nil {
		return false, nil
	}
	var row struct {
		Keys map[string]any
	}
	if err := json.Unmarshal(raw, &row); err != nil {
		return false, nil
	}
	want := CIDIdentityKey(cidText)
	for key := range row.Keys {
		if CIDIdentityKey(key) == want && want != "" {
			return true, nil
		}
	}
	return false, nil
}

func (t *RPCTransport) PinLocal(ctx context.Context, cidText string, recursive bool, timeout time.Duration) error {
	q := url.Values{"arg": {cidText}, "recursive": {fmt.Sprintf("%t", recursive)}, "offline": {"true"}}
	_, err := t.apiPost(ctx, "pin/add?"+q.Encode(), nil, "", timeout, 4096)
	return err
}

func (t *RPCTransport) Cat(ctx context.Context, arg string, limit int) ([]byte, error) {
	q := url.Values{"arg": {arg}, "offline": {"true"}, "length": {fmt.Sprint(limit)}}
	return t.apiPost(ctx, "cat?"+q.Encode(), nil, "", 5*time.Second, int64(limit))
}

func readLimited(res *http.Response, maxBytes int) (ReadResult, error) {
	body, err := io.ReadAll(io.LimitReader(res.Body, int64(maxBytes)+1))
	out := ReadResult{Status: res.StatusCode, ContentType: res.Header.Get("Content-Type")}
	if err != nil {
		out.Error = err.Error()
		return out, err
	}
	if len(body) > maxBytes {
		out.Error = "too_large"
		return out, nil
	}
	out.Body = body
	return out, nil
}

func publicURLError(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return "bad_url"
	}
	if u.User != nil {
		return "userinfo_url"
	}
	host := strings.Trim(u.Hostname(), "[]")
	var ips []net.IP
	if ip := net.ParseIP(host); ip != nil {
		ips = []net.IP{ip}
	} else {
		records, err := net.DefaultResolver.LookupIPAddr(context.Background(), host)
		if err != nil || len(records) == 0 {
			return "dns_error"
		}
		for _, record := range records {
			ips = append(ips, record.IP)
		}
	}
	for _, ip := range ips {
		if ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
			ip.IsMulticast() || ip.IsUnspecified() {
			return "non_public_ip"
		}
	}
	return ""
}

func (t *RPCTransport) fetchURL(ctx context.Context, rawURL string, maxBytes int, untrusted bool) ReadResult {
	if untrusted {
		if errText := publicURLError(rawURL); errText != "" {
			return ReadResult{Error: errText}
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return ReadResult{Error: err.Error()}
	}
	req.Header.Set("User-Agent", controlUserAgent)
	client := t.publicClient
	if !untrusted {
		client = &http.Client{Transport: t.publicClient.Transport}
	}
	res, err := client.Do(req)
	if err != nil {
		return ReadResult{Error: truncate(err.Error(), 160)}
	}
	defer res.Body.Close()
	out, _ := readLimited(res, maxBytes)
	return out
}

func (t *RPCTransport) FetchURL(ctx context.Context, rawURL string, maxBytes int) (ReadResult, error) {
	return t.fetchURL(ctx, rawURL, maxBytes, true), nil
}

func (t *RPCTransport) Read(ctx context.Context, cidText, path string, maxBytes int) (ReadResult, error) {
	target := t.ipfsGateway + "/ipfs/" + cidText + path
	return t.fetchURL(ctx, target, maxBytes, false), nil
}

type raceCandidate struct {
	name      string
	url       string
	untrusted bool
}

func joinIPFS(base, cidText, path string) string {
	return strings.TrimSuffix(base, "/") + "/ipfs/" + cidText + path
}

func (t *RPCTransport) raceGet(ctx context.Context, candidates []raceCandidate, maxBytes int) ReadResult {
	if len(candidates) == 0 {
		return ReadResult{Error: "no_candidate"}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	type result struct {
		name string
		row  ReadResult
	}
	ch := make(chan result, len(candidates))
	for _, candidate := range candidates {
		candidate := candidate
		go func() {
			row := t.fetchURL(ctx, candidate.url, maxBytes, candidate.untrusted)
			ch <- result{name: candidate.name, row: row}
		}()
	}
	var first result
	for i := 0; i < len(candidates); i++ {
		select {
		case row := <-ch:
			if first.name == "" {
				first = row
			}
			if row.row.Status == 200 && len(row.row.Body) != 0 {
				row.row.Winner = row.name
				return row.row
			}
		case <-ctx.Done():
			return ReadResult{Error: "race_timeout", Winner: "none"}
		}
	}
	first.row.Winner = first.name
	return first.row
}

func (t *RPCTransport) FetchIPFS(ctx context.Context, ref, upstreamGateway string, maxBytes int) (ReadResult, error) {
	cidText, path := SplitIPFSRef(ref)
	if cidText == "" {
		return ReadResult{Error: "not_ipfs_ref"}, nil
	}
	candidates := []raceCandidate{{name: "node", url: joinIPFS(t.ipfsGateway, cidText, path)}}
	if strings.HasPrefix(ref, "http://") || strings.HasPrefix(ref, "https://") {
		candidates = append(candidates, raceCandidate{name: "origin", url: ref, untrusted: true})
	}
	if upstreamGateway != "" {
		candidates = append(candidates, raceCandidate{name: "upstream", url: joinIPFS(upstreamGateway, cidText, path)})
	}
	for i, gateway := range t.config.FallbackGateways {
		if gateway != "" {
			candidates = append(candidates, raceCandidate{name: fmt.Sprintf("fallback-%d", i), url: joinIPFS(gateway, cidText, path)})
		}
	}
	unique := make([]raceCandidate, 0, len(candidates))
	seen := map[string]bool{}
	for _, candidate := range candidates {
		if !seen[candidate.url] {
			seen[candidate.url] = true
			unique = append(unique, candidate)
		}
	}
	return t.raceGet(ctx, unique, maxBytes), nil
}

func (t *RPCTransport) Add(ctx context.Context, body []byte, filename string) (string, error) {
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	part, err := writer.CreateFormFile("file", filename)
	if err != nil {
		return "", err
	}
	if _, err := part.Write(body); err != nil {
		return "", err
	}
	if err := writer.Close(); err != nil {
		return "", err
	}
	q := url.Values{"pin": {"true"}, "quieter": {"true"}}
	raw, err := t.apiPost(ctx, "add?"+q.Encode(), buf.Bytes(), writer.FormDataContentType(), 60*time.Second, 1<<20)
	if err != nil {
		return "", err
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) == 0 || lines[len(lines)-1] == "" {
		return "", errors.New("empty kubo add response")
	}
	var row struct{ Hash string }
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &row); err != nil {
		return "", err
	}
	if row.Hash == "" {
		return "", errors.New("kubo add missing hash")
	}
	return row.Hash, nil
}

func (t *RPCTransport) CloseIdleConnections() {
	if transport, ok := t.engine.Transport.(*http.Transport); ok {
		transport.CloseIdleConnections()
	}
	if transport, ok := t.ipfs.Transport.(*http.Transport); ok {
		transport.CloseIdleConnections()
	}
	if transport, ok := t.publicClient.Transport.(*http.Transport); ok {
		transport.CloseIdleConnections()
	}
}

var _ Transport = (*RPCTransport)(nil)

package control

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"time"
)

type RuntimeConfig struct {
	AcceleratorSocket string
	IPFSAPI           string
	IPFSGateway       string
	FallbackGateways  []string
	PublicGateway     string
	StatePath         string
	MetadataCacheSize int
	Bind              string
	Port              int
	Workers           int
	QueueSize         int
	Processor         ProcessorConfig
	Retry             RetryConfig
	EarlyWSRoots      bool
	LogoPreheat       bool
	LogoMetadata      bool
	LogoPort          int
	UnifiedSocket     string
	EnableSolana      bool
	PumpPortalWS      []string
	SolanaWSS         []string
	EnableBSC         bool
	EnableFlap        bool
	BSCWSS            []string
	BSCRPC            string
	BSCLookback       int
	ShrineBNBWS       string
	EnableFourMeme    bool
	FourMemeAPIBase   string
	ShadowPythonAPI   string
	ShadowChains      []string
}

func DefaultRuntimeConfig() RuntimeConfig {
	return RuntimeConfig{
		IPFSAPI: "http://127.0.0.1:5001", IPFSGateway: "http://127.0.0.1:8080",
		FallbackGateways: []string{"https://ipfs.filebase.io"},
		PublicGateway:    "http://127.0.0.1:8080", StatePath: "/data/state.sqlite",
		Bind: "127.0.0.1", Port: 18711, Workers: 4, QueueSize: 96, MetadataCacheSize: 10000,
		Processor: ProcessorConfig{FetchTimeout: 20 * time.Second, RaceTimeout: 7 * time.Second,
			MetaTimeout: 5 * time.Second, PinWait: 8 * time.Second, PathLimit: 4 << 20},
		Retry:        RetryConfig{Fast: []time.Duration{time.Second, 4 * time.Second}, Delay: 15 * time.Second, Max: 1},
		EarlyWSRoots: true, LogoPort: 30900,
		EnableSolana: true, EnableBSC: true, EnableFlap: true,
		PumpPortalWS: []string{"wss://pumpdev.io/ws"},
		BSCWSS:       []string{"wss://bsc-rpc.publicnode.com", "wss://bsc.drpc.org"}, BSCRPC: "https://bsc-rpc.publicnode.com",
		BSCLookback: 16, ShrineBNBWS: "",
	}
}

type runtimeSource interface {
	Run(context.Context)
}

type Runtime struct {
	Config    RuntimeConfig
	Shadow    *ShadowAuditor
	Store     *Store
	Transport Transport
	API       *ControlAPI
	APIURL    string

	cancel context.CancelFunc
	server *http.Server
}

func validateLoopbackBind(bind string) error {
	if bind == "" {
		return errors.New("control API bind is required")
	}
	if bind == "localhost" || bind == "::1" {
		return nil
	}
	ip := net.ParseIP(bind)
	if ip == nil || !ip.IsLoopback() {
		return errors.New("control API must bind loopback")
	}
	return nil
}

func splitCommaURLs(values []string) []string {
	out := []string{}
	for _, raw := range values {
		for _, part := range strings.Split(raw, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			duplicate := false
			for _, existing := range out {
				if existing == part {
					duplicate = true
					break
				}
			}
			if !duplicate {
				out = append(out, part)
			}
		}
	}
	return out
}

func controlHooks(platformEarly *EarlyRoots, logo *LogoFeed) Hooks {
	return Hooks{
		OfferImage: func(cand Candidate) bool {
			return platformEarly != nil && (cand.Chain == "bsc" || cand.Chain == "solana") && cand.ImageRef != "" &&
				platformEarly.Offer(cand.ImageRef, false)
		},
		AfterAdmit: func(cand Candidate) {
			if logo == nil {
				return
			}
			meta := cand.MetadataRef != ""
			ref := cand.ImageRef
			if meta {
				ref = cand.MetadataRef
			}
			if cidText := rootCID(ref); cidText != "" {
				logo.Offer(cidText, meta)
			}
		},
	}
}

func buildRuntimeSources(config RuntimeConfig, sink CandidateSink, solanaEarly, bscEarly EarlyOfferer) ([]runtimeSource, []string, map[string]bool) {
	sources := []runtimeSource{}
	names := []string{}
	flags := map[string]bool{
		"bsc": config.EnableBSC, "solana": config.EnableSolana, "robinhood": false,
		"fourmeme": config.EnableFourMeme, "solana_ws": len(config.PumpPortalWS) != 0,
		"bsc_ws": len(config.BSCWSS) != 0, "shrine_bnb_ws": config.ShrineBNBWS != "",
	}
	add := func(source runtimeSource, name string) {
		sources = append(sources, source)
		names = append(names, name)
	}
	if config.EnableBSC {
		if config.EnableFlap {
			urls := splitCommaURLs(config.BSCWSS)
			if len(urls) == 0 {
				add(&BSCFlapRPCSource{Name: "bsc-flap-rpc", RPCURL: config.BSCRPC, Sink: sink, Early: bscEarly, Lookback: config.BSCLookback}, "bsc-flap-rpc")
			} else {
				for i, endpoint := range urls {
					name := "bsc-flap-ws"
					if i != 0 {
						name = fmt.Sprintf("bsc-flap-ws-%d", i+1)
					}
					add(&BSCFlapWSSource{Name: name, URL: endpoint, Sink: sink, Early: bscEarly}, name)
				}
			}
		}
		if config.ShrineBNBWS != "" {
			add(&ShrineBNBSource{Name: "shrine-bnb", URL: config.ShrineBNBWS, Sink: sink, Early: bscEarly}, "shrine-bnb")
		}
		if config.EnableFourMeme {
			add(&FourMemeSource{Name: "fourmeme", Sink: sink, Early: bscEarly, APIBase: config.FourMemeAPIBase}, "fourmeme")
		}
	}
	if config.EnableSolana {
		// Field production treats PumpPortal-compatible endpoints as pumpdev by default.
		for i, endpoint := range splitCommaURLs(config.PumpPortalWS) {
			name := "pumpdev"
			if i != 0 {
				name = fmt.Sprintf("pumpdev-%d", i+1)
			}
			add(&PumpPortalSource{Name: name, URL: endpoint, Sink: sink, Early: solanaEarly}, name)
		}
		for i, endpoint := range splitCommaURLs(config.SolanaWSS) {
			name := "solana-logs-ws"
			if i != 0 {
				name = fmt.Sprintf("solana-logs-ws-%d", i+1)
			}
			add(&SolanaLogsSource{Name: name, URL: endpoint, Sink: sink, Early: solanaEarly}, name)
		}
	}
	return sources, names, flags
}

// StartRuntime wires store, workers, sources and the private control API. It is
// the strangler replacement for the Python control-plane process, not the public gateway.
func StartRuntime(parent context.Context, config RuntimeConfig) (*Runtime, error) {
	if err := validateLoopbackBind(config.Bind); err != nil {
		return nil, err
	}
	if config.Port < 0 || config.Port > 65535 {
		return nil, errors.New("invalid control API port")
	}
	if config.Workers <= 0 {
		config.Workers = 4
	}
	if config.QueueSize <= 0 {
		config.QueueSize = 96
	}
	if config.StatePath == "" {
		return nil, errors.New("state path is required")
	}
	transport, err := NewRPCTransport(RPCTransportConfig{AcceleratorSocket: config.AcceleratorSocket,
		IPFSAPI: config.IPFSAPI, IPFSGateway: config.IPFSGateway, FallbackGateways: config.FallbackGateways})
	if err != nil {
		return nil, err
	}
	var platformEarly, solanaEarly, bscEarly *EarlyRoots
	if config.EarlyWSRoots {
		platformEarly = NewEarlyRoots(transport, "platform")
		solanaEarly = NewEarlyRoots(transport, "solana")
		bscEarly = NewEarlyRoots(transport, "bsc")
	}
	var logo *LogoFeed
	if config.LogoPreheat && (config.LogoMetadata || config.UnifiedSocket != "") {
		logo, err = NewLogoFeed(config.LogoPort, config.UnifiedSocket)
		if err != nil {
			return nil, err
		}
	}
	store, err := OpenStore(config.StatePath, config.MetadataCacheSize, controlHooks(platformEarly, logo))
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	queue := make(chan Candidate, config.QueueSize)
	for i := 0; i < config.Workers; i++ {
		go Worker(ctx, queue, store, transport, config.Processor, config.Retry)
	}
	status := NewSourceStatus()
	sink := CandidateSink{Store: store, Queue: queue, Sources: status}
	sources, names, flags := buildRuntimeSources(config, sink, solanaEarly, bscEarly)
	for _, source := range sources {
		go source.Run(ctx)
	}
	started := time.Now()
	var shadow *ShadowAuditor
	if config.ShadowPythonAPI != "" {
		shadow, err = NewShadowAuditor(store, config.ShadowPythonAPI, config.ShadowChains...)
		if err != nil {
			cancel()
			_ = store.Close()
			return nil, err
		}
		go shadow.Run(ctx)
	}
	api := &ControlAPI{Store: store, Queue: queue, Started: started, PublicGateway: config.PublicGateway,
		SourceNames: names, SourceStatus: status, Sources: flags, Engine: transport, Shadow: shadow}
	listener, err := net.Listen("tcp", net.JoinHostPort(config.Bind, fmt.Sprintf("%d", config.Port)))
	if err != nil {
		cancel()
		_ = store.Close()
		return nil, err
	}
	server := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 10 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192}
	go func() {
		<-ctx.Done()
		_ = server.Close()
	}()
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("control API serve error: %v", err)
		}
	}()
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if snapshot, err := store.Snapshot(); err == nil {
					log.Printf("heartbeat queue=%d candidates=%d images=%v retries=%d",
						len(queue), snapshot.Candidates, snapshot.Images, snapshot.Counters["retries_scheduled"])
				}
			}
		}
	}()
	schemeHost := listener.Addr().String()
	return &Runtime{Config: config, Shadow: shadow, Store: store, Transport: transport, API: api, APIURL: "http://" + schemeHost,
		cancel: cancel, server: server}, nil
}

func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	r.cancel()
	_ = r.server.Close()
	return r.Store.Close()
}

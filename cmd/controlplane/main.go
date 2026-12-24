package main

import (
	"context"
	"flag"
	"ipfs-accelerator/internal/control"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func envString(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func envBool(name string, fallback bool) bool {
	value, ok := os.LookupEnv(name)
	if !ok || value == "" {
		return fallback
	}
	switch strings.ToLower(value) {
	case "0", "false", "no", "off":
		return false
	default:
		return true
	}
}

func envFloat(name string, fallback float64) float64 {
	value, err := strconv.ParseFloat(envString(name, ""), 64)
	if err != nil {
		return fallback
	}
	return value
}

func envInt(name string, fallback int) int {
	value, err := strconv.Atoi(envString(name, ""))
	if err != nil {
		return fallback
	}
	return value
}

func secondsList(raw string, fallback []time.Duration) []time.Duration {
	if strings.TrimSpace(raw) == "" {
		return fallback
	}
	var out []time.Duration
	for _, part := range strings.Split(raw, ",") {
		seconds, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
		if err != nil || seconds < 0 {
			return fallback
		}
		out = append(out, time.Duration(seconds*float64(time.Second)))
	}
	return out
}

func csv(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func main() {
	defaults := control.DefaultRuntimeConfig()
	socket := flag.String("accelerator-socket", envString("ACCELERATOR_SOCKET", ""), "private accelerator unix socket")
	ipfsAPI := flag.String("ipfs-api", envString("IPFS_API", defaults.IPFSAPI), "local Kubo RPC")
	ipfsGateway := flag.String("ipfs-gateway", envString("IPFS_GATEWAY", defaults.IPFSGateway), "local Kubo gateway")
	publicGateway := flag.String("public-gateway", envString("PUBLIC_GATEWAY", defaults.PublicGateway), "gateway URL embedded in token API rows")
	state := flag.String("state", envString("STATE_DB", defaults.StatePath), "control-plane SQLite path")
	bind := flag.String("bind", envString("BIND", defaults.Bind), "loopback control API bind")
	port := flag.Int("port", envInt("PORT", envInt("API_PORT", defaults.Port)), "control API port")
	workers := flag.Int("workers", envInt("WORKERS", defaults.Workers), "processor workers")
	queueSize := flag.Int("queue-size", envInt("QUEUE_SIZE", defaults.QueueSize), "bounded admission queue")
	metadataCache := flag.Int("metadata-cache-entries", envInt("METADATA_CACHE_ENTRIES", defaults.MetadataCacheSize), "metadata parse cache entries")
	fetchTimeout := flag.Float64("fetch-timeout", envFloat("FETCH_TIMEOUT", 20), "external fetch timeout seconds")
	raceTimeout := flag.Float64("race-timeout", envFloat("RACE_TIMEOUT", 7), "engine warm timeout seconds")
	metaTimeout := flag.Float64("meta-timeout", envFloat("META_TIMEOUT", 5), "metadata fetch timeout seconds")
	pinWait := flag.Float64("pin-wait", envFloat("PIN_WAIT", 8), "pin wait seconds")
	imagePrefetchMB := flag.Int("image-prefetch-mb", envInt("IMAGE_PREFETCH_MB", 4), "UnixFS path image budget MiB")
	retryDelay := flag.Float64("retry-delay", envFloat("RETRY_DELAY", 15), "slow retry delay seconds")
	retryMax := flag.Int("retry-max", envInt("RETRY_MAX", 1), "maximum slow retry attempt")
	retryFast := flag.String("retry-fast", envString("RETRY_FAST", "1,4"), "comma separated fast retry seconds")
	fallbacks := flag.String("ipfs-fallback-gateways", envString("IPFS_FALLBACK_GATEWAYS", strings.Join(defaults.FallbackGateways, ",")), "comma separated fallback gateway keys")
	pumpWS := flag.String("pumpportal-ws", envString("PUMPPORTAL_WS", strings.Join(defaults.PumpPortalWS, ",")), "comma separated PumpPortal-compatible websocket URLs")
	solanaWSS := flag.String("solana-wss", envString("SOLANA_WSS", ""), "comma separated Solana JSON-RPC websocket URLs")
	bscWSS := flag.String("bsc-wss", envString("BSC_WSS", strings.Join(defaults.BSCWSS, ",")), "comma separated BSC websocket URLs")
	bscRPC := flag.String("bsc-rpc", envString("BSC_RPC", defaults.BSCRPC), "BSC HTTP RPC URL")
	bscLookback := flag.Int("bsc-lookback", envInt("BSC_LOOKBACK", defaults.BSCLookback), "initial BSC log lookback")
	shrineWS := flag.String("shrine-bnb-ws", envString("SHRINE_BNB_WS", "wss://api.shrine.trade/bnb/api/launches/ws?protocols=FLAP"), "Shrine BNB websocket URL")
	enableFeed := flag.Bool("enable-feed", envBool("ENABLE_FEED", true), "master feed switch")
	enableSolana := flag.Bool("enable-solana", envBool("ENABLE_SOLANA", true), "enable Solana sources")
	enableBSC := flag.Bool("enable-bsc", envBool("ENABLE_BSC", true), "enable BSC sources")
	enableFlap := flag.Bool("enable-flap", envBool("ENABLE_FLAP", true), "enable BSC Flap source")
	enableShrine := flag.Bool("enable-shrine", envBool("ENABLE_SHRINE", false), "enable Shrine source")
	enableFourMeme := flag.Bool("enable-fourmeme", envBool("ENABLE_FOURMEME", false), "enable FourMeme polling")
	earlyRoots := flag.Bool("early-ws-roots", envBool("EARLY_WS_ROOTS", true), "speculative root prewarm")
	logoPreheat := flag.Bool("logo-preheat", envBool("LOGO_PREHEAT", false), "offer accepted roots to enhanced sidecar")
	logoMetadata := flag.Bool("logo-metadata", envBool("LOGO_METADATA", false), "offer metadata through enhanced sidecar")
	logoPort := flag.Int("logo-port", envInt("LOGO_PORT", defaults.LogoPort), "enhanced sidecar loopback port")
	shadowPythonAPI := flag.String("shadow-python-api", envString("SHADOW_PYTHON_API", ""), "optional loopback Python control API for active-active shadow comparison")
	shadowChains := flag.String("shadow-chains", envString("SHADOW_CHAINS", ""), "optional comma separated chain filter for shadow comparison")
	flag.Parse()

	if *socket == "" {
		log.Fatal("specify -accelerator-socket or ACCELERATOR_SOCKET")
	}
	config := control.DefaultRuntimeConfig()
	config.AcceleratorSocket = *socket
	config.IPFSAPI = *ipfsAPI
	config.IPFSGateway = *ipfsGateway
	config.PublicGateway = *publicGateway
	config.StatePath = *state
	config.Bind = *bind
	config.Port = *port
	config.Workers = *workers
	config.QueueSize = *queueSize
	config.MetadataCacheSize = *metadataCache
	config.FallbackGateways = csv(*fallbacks)
	config.Processor.FetchTimeout = time.Duration(*fetchTimeout * float64(time.Second))
	config.Processor.RaceTimeout = time.Duration(*raceTimeout * float64(time.Second))
	config.Processor.MetaTimeout = time.Duration(*metaTimeout * float64(time.Second))
	config.Processor.PinWait = time.Duration(*pinWait * float64(time.Second))
	if *imagePrefetchMB < 1 || *imagePrefetchMB > 16 {
		log.Fatal("image-prefetch-mb must be 1..16")
	}
	config.Processor.PathLimit = *imagePrefetchMB << 20
	config.Retry.Delay = time.Duration(*retryDelay * float64(time.Second))
	config.Retry.Max = *retryMax
	config.Retry.Fast = secondsList(*retryFast, config.Retry.Fast)
	config.EarlyWSRoots = *earlyRoots
	config.LogoPreheat = *logoPreheat
	config.LogoMetadata = *logoMetadata
	config.LogoPort = *logoPort
	config.UnifiedSocket = envString("UNIFIED_SOCKET", "")
	config.ShadowPythonAPI = *shadowPythonAPI
	config.ShadowChains = csv(*shadowChains)
	config.EnableSolana = *enableFeed && *enableSolana
	config.PumpPortalWS = csv(*pumpWS)
	config.SolanaWSS = csv(*solanaWSS)
	config.EnableBSC = *enableFeed && *enableBSC
	config.EnableFlap = *enableFlap
	config.BSCWSS = csv(*bscWSS)
	config.BSCRPC = *bscRPC
	config.BSCLookback = *bscLookback
	if *enableShrine {
		config.ShrineBNBWS = *shrineWS
	} else {
		config.ShrineBNBWS = ""
	}
	config.EnableFourMeme = *enableFourMeme

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runtime, err := control.StartRuntime(ctx, config)
	if err != nil {
		log.Fatal(err)
	}
	defer runtime.Close()
	log.Printf("control plane listening api=%s state=%s workers=%d queue=%d", runtime.APIURL, config.StatePath, config.Workers, config.QueueSize)
	<-ctx.Done()
}

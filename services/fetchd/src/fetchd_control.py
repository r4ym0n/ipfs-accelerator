"""Runtime wiring, configuration, health API and process entrypoint."""
import argparse
import json
import logging
import os
import queue
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

if __package__:
    from .fetchd_core import *  # noqa: F401,F403
    from .fetchd_ingest import (BscFlapSource, BscFlapWSSource, FourMemeSource, PumpPortalWSSource,
                                RobinhoodChordSource, ShrineLaunchWSSource, SolanaChordSource,
                                SolanaLogsWSSource, register_sources, source_startup)
    from .fetchd_processor import EarlyRoots, Processor, worker
    from .fetchd_solana_grpc import SolanaGrpcSource
    from .fetchd_solana_preprocessed import SolanaPreprocessedSource
    from .fetchd_store import Store
    from .fetchd_transport import wait_ipfs
else:
    from fetchd_core import *  # noqa: F401,F403
    from fetchd_ingest import (BscFlapSource, BscFlapWSSource, FourMemeSource, PumpPortalWSSource,
                               RobinhoodChordSource, ShrineLaunchWSSource, SolanaChordSource,
                               SolanaLogsWSSource, register_sources, source_startup)
    from fetchd_processor import EarlyRoots, Processor, worker
    from fetchd_solana_grpc import SolanaGrpcSource
    from fetchd_solana_preprocessed import SolanaPreprocessedSource
    from fetchd_store import Store
    from fetchd_transport import wait_ipfs

log = logging.getLogger("fetchd")
def heartbeat(args, store, q):
    while True:
        snap = store.snapshot()
        counters = snap["counters"]
        errors = sum(v for k, v in counters.items() if k.endswith("_errors"))
        log.info("heartbeat queue=%d candidates=%d images_ok=%d images_failed=%d retries=%d errors=%d",
                 q.qsize(), snap["candidates"], snap["images"].get("ok", 0),
                 snap["images"].get("failed", 0), counters.get("retries_scheduled", 0), errors)
        time.sleep(args.log_heartbeat_interval)

def prometheus_label(value):
    return str(value).replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')

def render_fetchd_prometheus(snapshot):
    """Export curated low-cardinality fetchd counters alongside engine metrics."""
    groups = {}

    def add(name, help_text, kind, value, labels=None):
        key = (name, help_text, kind)
        label_text = ""
        if labels:
            label_text = "{" + ",".join(f'{k}="{prometheus_label(v)}"' for k, v in labels.items()) + "}"
        groups.setdefault(key, []).append(f"{name}{label_text} {float(value):g}")

    fixed = {
        "candidates_seen": ("candidates_seen_total", "Candidates admitted for processing."),
        "direct_written": ("direct_written_total", "Successful direct accelerator writes."),
        "direct_miss": ("direct_miss_total", "Failed direct accelerator writes."),
        "pin_background": ("pin_background_total", "Verified imports whose pin continued in the background."),
        "pin_background_refresh": ("pin_background_refresh_total", "Pins refreshed after the original pin stayed pending."),
        "pin_background_failed": ("pin_background_failed_total", "Background pin refreshes not known to complete."),
        "metadata_parse_cache_hit": ("metadata_parse_cache_hit_total", "Exact metadata parse cache hits."),
        "metadata_parse_cache_store": ("metadata_parse_cache_store_total", "Exact metadata parse cache stores."),
        "images_dedup_hit": ("images_dedup_hit_total", "Image deduplication hits."),
        "images_local_hit": ("images_local_hit_total", "Image local cache hits."),
        "queue_dropped": ("queue_dropped_total", "Candidates dropped because the queue was full."),
        "retries_scheduled": ("retries_scheduled_total", "Retry tasks scheduled."),
        "retry_dropped": ("retry_dropped_total", "Retry tasks dropped."),
        "gave_up": ("gave_up_total", "Candidates abandoned after retries."),
        "worker_errors": ("worker_errors_total", "Worker exceptions."),
    }
    counters = snapshot.get("counters", {})
    for key, (suffix, help_text) in fixed.items():
        if key in counters:
            add("ipfs_fetchd_" + suffix, help_text, "counter", counters[key])

    for key, value in counters.items():
        if key.startswith("feed_events_"):
            rest = key[len("feed_events_"):]
            chain, sep, source = rest.partition("_")
            if sep and source:
                add("ipfs_fetchd_feed_events_total", "Valid feed events accepted for admission.", "counter", value,
                    {"chain": chain, "source": source})
        elif key.startswith("feed_connections_"):
            rest = key[len("feed_connections_"):]
            chain, sep, source = rest.partition("_")
            if sep and source:
                add("ipfs_fetchd_feed_connections_total", "Feed connection or reconnection count.", "counter", value,
                    {"chain": chain, "source": source})
        elif key.startswith("preheat_"):
            rest = key[len("preheat_"):]
            outcome = ""
            for suffix in ("_ok", "_failed"):
                if rest.endswith(suffix):
                    outcome = suffix[1:]
                    rest = rest[:-len(suffix)]
                    break
            chain, sep, source = rest.partition("_")
            if outcome and sep and source:
                add("ipfs_fetchd_preheat_total", "Completed preheat attempts.", "counter", value,
                    {"chain": chain, "source": source, "ok": "true" if outcome == "ok" else "false"})

    intake = snapshot.get("intake", {})
    for key, suffix, help_text in (
            ("unbound_refs_admitted", "intake_unbound_refs_admitted_total", "Unbound content references admitted to speculative prewarming."),
            ("unbound_duplicate", "intake_unbound_duplicate_total", "Unbound content references suppressed by short-term dedupe."),
            ("unbound_rate_limited", "intake_unbound_rate_limited_total", "Unbound signals suppressed by source/trust rate limits."),
            ("source_shape_rejected", "intake_source_shape_rejected_total", "Signals rejected because a registered source emitted an undeclared kind/trust shape.")):
        if key in intake:
            add("ipfs_fetchd_" + suffix, help_text, "counter", intake[key])
    if "unbound_dedupe_entries" in intake:
        add("ipfs_fetchd_intake_unbound_dedupe_entries", "Live unbound intake dedupe keys.", "gauge",
            intake["unbound_dedupe_entries"])
    for row in intake.get("result_stats", ()):
        labels = {key: row[key] for key in ("chain", "source", "kind", "trust", "reason")}
        add("ipfs_fetchd_intake_admissions_total", "Unified admission outcomes by reason.", "counter", row["count"], labels)
    for row in intake.get("lag_stats", ()):
        labels = {key: row[key] for key in ("chain", "source", "kind", "trust", "basis")}
        add("ipfs_fetchd_intake_lag_ms_sum", "Total milliseconds behind the first observed equivalent signal.", "counter",
            row["total_ms"], labels)
        add("ipfs_fetchd_intake_lag_ms_count", "Observations behind the first equivalent signal.", "counter",
            row["count"], labels)

    for status, count in snapshot.get("images", {}).items():
        add("ipfs_fetchd_images", "Rows in the image result store by status.", "gauge", count, {"status": status})
    add("ipfs_fetchd_candidates", "Rows in the candidate store.", "gauge", snapshot.get("candidates", 0))
    add("ipfs_fetchd_metadata_cache_entries", "Rows in the exact metadata parse cache.", "gauge", snapshot.get("metadata_cache", 0))

    out = []
    for (name, help_text, kind), rows in sorted(groups.items()):
        out.extend((f"# HELP {name} {help_text}", f"# TYPE {name} {kind}"))
        out.extend(rows)
    return "\n".join(out) + ("\n" if out else "")

def source_race(counters):
    """按来源汇总：首到次数、作为重复到达的次数与平均落后毫秒。"""
    out = {}
    for k, v in counters.items():
        for prefix, field in (("token_first_", "first"), ("token_dup_lag_ms_", "lag_ms_sum"),
                              ("token_dup_", "dup")):
            if k.startswith(prefix):
                out.setdefault(k[len(prefix):], {})[field] = v
                break
    for v in out.values():
        if v.get("dup"):
            v["avg_lag_ms"] = int(v.pop("lag_ms_sum", 0) / v["dup"])
        v.pop("lag_ms_sum", None)
    return out

def make_health(args, store, q, started, sources):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args_):
            return

        def send_json(self, obj, status=200):
            body = json.dumps(obj, ensure_ascii=False, sort_keys=True).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/metrics/prometheus":
                engine = os.getenv("ACCELERATOR_SOCKET")
                if not engine or args.bind not in ("127.0.0.1", "localhost", "::1"):
                    self.send_error(404)
                    return
                try:
                    body = unix_post(engine, "/v1/metrics", None, {}, 2, 1 << 20, method="GET")
                    extra = render_fetchd_prometheus(store.snapshot()).encode()
                    if extra:
                        body = body.rstrip(b"\n") + b"\n" + extra
                except (OSError, http.client.HTTPException):
                    self.send_error(503)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if parsed.path in ("/health", "/metrics"):
                snap = store.snapshot()
                snap.update({
                    "ok": True,
                    "uptime_s": int(time.time() - started),
                    "queue": q.qsize(),
                    "latency": LATENCY.summary(),
                    "source_race": source_race(snap["counters"]),
                    "sources": {
                        "bsc": args.enable_bsc,
                        "shrine_bnb_ws": bool(args.shrine_bnb_ws),
                        "bsc_ws": bool(args.bsc_wss),
                        "solana": args.enable_solana,
                        "solana_ws": bool(args.pumpportal_ws),
                        "robinhood": args.enable_robinhood,
                        "fourmeme": args.enable_fourmeme,
                        "running": [x.name for x in sources if x.is_alive()],
                        "last_errors": {x.name: getattr(x, "last_error", "") for x in sources
                                        if getattr(x, "last_error", "")},
                    },
                })
                self.send_json(snap)
                return
            if parsed.path == "/images":
                qs = urllib.parse.parse_qs(parsed.query)
                try:
                    limit = min(200, max(1, int((qs.get("limit") or ["50"])[0])))
                except ValueError:
                    limit = 50
                self.send_json({"images": store.recent_images(limit)})
                return
            if parsed.path.startswith("/tokens/"):
                parts = [urllib.parse.unquote(x) for x in parsed.path.split("/") if x]
                if len(parts) == 3:
                    row = store.token_get(parts[1], parts[2])
                    if row:
                        if row.get("cid"):
                            row["gateway_url"] = args.public_gateway.rstrip("/") + "/ipfs/" + row["cid"]
                        self.send_json(row)
                    else:
                        self.send_json({"error": "not_found"}, 404)
                    return
            self.send_json({"error": "not_found"}, 404)

    return ThreadingHTTPServer((args.bind, args.port), Handler)

def env_bool(name, default):
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.lower() not in ("0", "false", "no", "off")

def parse_args(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--early-ws-roots", action="store_true", help="start bounded direct work before the worker queue")
    ap.add_argument("--accelerator-socket", default=os.environ.get("ACCELERATOR_SOCKET", ""))
    ap.add_argument("--ipfs-api", default=os.environ.get("IPFS_API", "http://127.0.0.1:5001"))
    ap.add_argument("--ipfs-gateway", default=os.environ.get("IPFS_GATEWAY", "http://127.0.0.1:8080"))
    ap.add_argument("--public-gateway", default=os.environ.get("PUBLIC_GATEWAY", "http://127.0.0.1:8080"))
    ap.add_argument("--state", default=os.environ.get("STATE_DB", "/data/memecoin-image-fetchd.sqlite"))
    ap.add_argument("--bind", default=os.environ.get("BIND", "0.0.0.0"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8711")))
    ap.add_argument("--workers", type=int, default=int(os.environ.get("WORKERS", "4")))
    ap.add_argument("--queue-size", type=int, default=int(os.environ.get("QUEUE_SIZE", "500")))
    ap.add_argument("--retry-max", type=int, default=int(os.environ.get("RETRY_MAX", "2")))
    ap.add_argument("--retry-delay", type=float, default=float(os.environ.get("RETRY_DELAY", "15")))
    ap.add_argument("--retry-fast", default=os.environ.get("RETRY_FAST", "0.5,1,2,4,8"))
    ap.add_argument("--log-heartbeat-interval", type=float,
                    default=float(os.environ.get("LOG_HEARTBEAT_INTERVAL", "60")))
    ap.add_argument("--fetch-timeout", type=float, default=float(os.environ.get("FETCH_TIMEOUT", "20")))
    ap.add_argument("--race-timeout", type=float, default=float(os.environ.get("RACE_TIMEOUT", "25")))
    ap.add_argument("--meta-timeout", type=float, default=float(os.environ.get("META_TIMEOUT", "5")))
    ap.add_argument("--pin-wait", type=float, default=float(os.environ.get("PIN_WAIT", "45")))
    ap.add_argument("--pin-rescue-wait", type=float, default=float(os.environ.get("PIN_RESCUE_WAIT", "3")))
    ap.add_argument("--metadata-cache-entries", type=int,
                    default=int(os.environ.get("METADATA_CACHE_ENTRIES", "10000")))
    ap.add_argument("--ipfs-fallback-gateways",
                    default=os.environ.get("IPFS_FALLBACK_GATEWAYS", DEFAULT_FALLBACK_GATEWAYS))
    ap.add_argument("--shrine-bnb-ws", default=os.environ.get("SHRINE_BNB_WS", SHRINE_BNB_WS))
    ap.add_argument("--bsc-rpc", default=os.environ.get("INTAKE_BSC_FLAP_RPC_ENDPOINT", DEFAULT_BSC_RPC))
    ap.add_argument("--bsc-wss", default=os.environ.get("INTAKE_BSC_FLAP_WSS_ENDPOINT", ""))
    ap.add_argument("--bsc-lookback", type=int, default=int(os.environ.get("BSC_LOOKBACK", "1200")))
    ap.add_argument("--pumpportal-ws", default=os.environ.get("INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT", ""))
    ap.add_argument("--solana-wss", default=os.environ.get("INTAKE_SOLANA_LOGS_WSS_ENDPOINT", ""))
    ap.add_argument("--solana-grpc", default=os.environ.get("INTAKE_SOLANA_GRPC_ENDPOINT", ""))
    ap.add_argument("--solana-grpc-token", default=os.environ.get("INTAKE_SOLANA_GRPC_TOKEN", ""))
    ap.add_argument("--solana-preprocessed-wss", default=os.environ.get("INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT", ""))
    ap.add_argument("--chord-base", default=os.environ.get("CHORD_BASE_URL", CHORD))
    ap.add_argument("--solana-interval", type=float, default=float(os.environ.get("SOLANA_INTERVAL", "10")))
    ap.add_argument("--robinhood-interval", type=float, default=float(os.environ.get("ROBINHOOD_INTERVAL", "60")))
    ap.add_argument("--robinhood-tags", default=os.environ.get("ROBINHOOD_TAGS", "meme"))
    ap.add_argument("--fourmeme-interval", type=float, default=float(os.environ.get("FOURMEME_INTERVAL", "15")))
    ap.add_argument("--fourmeme-base", default=os.environ.get("FOURMEME_API_BASE", "https://four.meme/meme-api/v1"))
    ap.add_argument("--enable-bsc", action=argparse.BooleanOptionalAction, default=env_bool("INTAKE_BSC_ENABLED", True))
    ap.add_argument("--enable-solana", action=argparse.BooleanOptionalAction, default=env_bool("INTAKE_SOLANA_ENABLED", True))
    ap.add_argument("--enable-robinhood", action=argparse.BooleanOptionalAction,
                    default=env_bool("ENABLE_ROBINHOOD", True))
    ap.add_argument("--enable-fourmeme", action=argparse.BooleanOptionalAction,
                    default=env_bool("INTAKE_BSC_FOURMEME_ENABLED", False))
    ap.add_argument("--chord-delta", action="store_true", help="skip the initial Solana Chord list on startup")
    ap.add_argument("--solana-chord-poll", action=argparse.BooleanOptionalAction,
                    default=env_bool("SOLANA_CHORD_POLL", True))
    return ap.parse_args(argv)

def solana_ws_sources(args, q, store, source_cls=None, logs_source_cls=None):
    """Build PumpPortal-compatible and standard Solana websocket sources."""
    urls = split_ws_urls(args.pumpportal_ws)
    chain_urls = split_ws_urls(getattr(args, "solana_wss", ""))
    if not (urls or chain_urls):
        return []
    early = EarlyRoots(args.accelerator_socket, args.ipfs_api, source="solana", store=store) if args.early_ws_roots else None
    if early and store is not None:
        store.register_metadata_prewarmer("solana", early)
    source_cls = source_cls or PumpPortalWSSource
    logs_source_cls = logs_source_cls or SolanaLogsWSSource
    base_name = getattr(source_cls, "default_source_name", "pumpportal-ws")
    out = []
    for i, url in enumerate(urls):
        name = base_name if i == 0 else f"{base_name}-{i + 1}"
        out.append(source_cls(q, store, url, name=name))
    logs_name_counts = {}
    for url in chain_urls:
        host = urllib.parse.urlsplit(url).hostname or ""
        is_helius = host == "helius-rpc.com" or host.endswith(".helius-rpc.com")
        base = "solana-helius-logs-ws" if is_helius else "solana-logs-ws"
        logs_name_counts[base] = logs_name_counts.get(base, 0) + 1
        count = logs_name_counts[base]
        name = base if count == 1 else f"{base}-{count}"
        out.append(logs_source_cls(q, store, url, name=name))
    return out

def solana_grpc_sources(args, q, store, grpc_source_cls=None):
    """Build optional Yellowstone gRPC sources; empty endpoint disables them."""
    endpoints = split_ws_urls(getattr(args, "solana_grpc", ""))
    if not endpoints:
        return []
    token = (getattr(args, "solana_grpc_token", "") or "").strip()
    if not token:
        raise ValueError("INTAKE_SOLANA_GRPC_TOKEN is required when INTAKE_SOLANA_GRPC_ENDPOINT is set")
    source_cls = grpc_source_cls or SolanaGrpcSource
    out = []
    for i, endpoint in enumerate(endpoints):
        name = "solana-grpc" if i == 0 else f"solana-grpc-{i + 1}"
        out.append(source_cls(q, store, endpoint, token, name=name))
    return out

def solana_preprocessed_sources(args, q, store, source_cls=None):
    """Build optional paid Helius preprocessed speculative sources."""
    urls = split_ws_urls(getattr(args, "solana_preprocessed_wss", ""))
    if not urls:
        return []
    source_cls = source_cls or SolanaPreprocessedSource
    out = []
    for i, url in enumerate(urls):
        name = "solana-preprocessed" if i == 0 else f"solana-preprocessed-{i + 1}"
        out.append(source_cls(q, store, url, name=name))
    return out

def main(bsc_factory=None, argv=None, store_cls=None, processor_cls=None, solana_source_cls=None,
         solana_logs_source_cls=None, solana_grpc_source_cls=None, solana_preprocessed_source_cls=None,
         heartbeat_func=None, startup_func=None, extra_source_factories=None):
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args(argv)
    args.ipfs_fallback_gateways = [x.strip() for x in args.ipfs_fallback_gateways.split(",") if x.strip()]
    args.retry_fast = [float(x) for x in args.retry_fast.split(",") if x.strip()]
    log.info("starting fetchd workers=%d queue=%d", args.workers, args.queue_size)
    wait_ipfs(args.ipfs_api)
    store_cls = store_cls or Store
    processor_cls = processor_cls or Processor
    store = store_cls(args.state, metadata_cache_entries=args.metadata_cache_entries)
    if args.early_ws_roots and args.accelerator_socket:
        store.speculative_hints = EarlyRoots(args.accelerator_socket, args.ipfs_api, source="platform", store=store)
    q = queue.Queue(maxsize=args.queue_size)
    started = time.time()
    for i in range(args.workers):
        threading.Thread(target=worker, args=(q, args, store, processor_cls), daemon=True,
                         name=f"worker-{i}").start()
    sources = []
    if args.enable_bsc and bsc_factory:
        sources.extend(bsc_factory(args, q, store))
    elif args.enable_bsc:
        if args.shrine_bnb_ws:
            sources.append(ShrineLaunchWSSource(q, store, args.shrine_bnb_ws))
        if args.bsc_wss:
            sources.append(BscFlapWSSource(q, store, args.bsc_wss))
        else:
            sources.append(BscFlapSource(q, store, rpc_url=args.bsc_rpc, lookback=args.bsc_lookback))
        if args.enable_fourmeme:
            sources.append(FourMemeSource(q, store, interval=args.fourmeme_interval,
                                          base_url=args.fourmeme_base))
    if args.enable_solana:
        solana_sources = solana_ws_sources(args, q, store, source_cls=solana_source_cls,
                                           logs_source_cls=solana_logs_source_cls)
        solana_sources.extend(solana_grpc_sources(args, q, store, grpc_source_cls=solana_grpc_source_cls))
        confirmed_sources = list(solana_sources)
        solana_sources.extend(solana_preprocessed_sources(args, q, store, source_cls=solana_preprocessed_source_cls))
        sources.extend(solana_sources)
        if args.solana_chord_poll or not confirmed_sources:
            sources.append(SolanaChordSource(q, store, interval=args.solana_interval,
                                             base_url=args.chord_base, delta=args.chord_delta))
    if args.enable_robinhood:
        rh_tags = [x.strip() for x in args.robinhood_tags.split(",") if x.strip()]
        sources.append(RobinhoodChordSource(q, store, interval=args.robinhood_interval,
                                            base_url=args.chord_base, tags=rh_tags))
    for factory in extra_source_factories or ():
        sources.extend(factory(args, q, store))
    register_sources(sources)
    (startup_func or source_startup)(sources)
    for src in sources:
        src.start()
    threading.Thread(target=heartbeat_func or heartbeat, args=(args, store, q), daemon=True, name="heartbeat").start()
    server = make_health(args, store, q, started, sources)
    log.info("api listening bind=%s port=%d sources=%s", args.bind, args.port,
             ",".join(x.name for x in sources))
    server.serve_forever()

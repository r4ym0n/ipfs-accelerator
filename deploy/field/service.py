"""Field release accepts configured Solana and BSC launch feeds."""
import asyncio
import logging
import queue
from dataclasses import replace
from telemetry import emit
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
import websockets
import fetchd as f
import bsc
import logo_feed


def root(ref):
    if not isinstance(ref, str) or len(ref) > 4096:
        return ''
    cid, path = f.split_ipfs_ref(ref.split('?',1)[0].split('#',1)[0])
    if not cid or path or len(cid) > 100:
        return ''
    return cid if f.supported_root(cid) else ''


def parse(event):
    if not isinstance(event,dict):
        return
    e = event['data'] if isinstance(event.get('data'),dict) else event
    mint = e.get('mint') or e.get('token')
    if (e.get('txType') not in (None,'create') or not isinstance(mint,str)
            or not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint)):
        return
    meta = root(e.get('uri') or e.get('metadataUri') or e.get('metadata_uri'))
    return mint, meta


class FieldStore(f.Store):
    def __init__(self,path,metadata_cache_entries=10000):
        super().__init__(path,metadata_cache_entries=metadata_cache_entries)
        self.logo_feed = logo_feed.configured()
        mode = self.db.execute("pragma journal_mode=WAL").fetchone()[0]
        self.db.execute("pragma synchronous=FULL")
        emit("sqlite",journal=mode,synchronous="FULL")


    def offer_image(self, cand):
        offered = super().offer_image(cand)
        emit('image_hint', chain=cand.chain, source=cand.source, token=cand.token,
             offered=offered, has_metadata=bool(cand.metadata_ref),
             cid=f.cid_from_ref(f.image_hint(cand.image_ref)),
             age_ms=round((time.monotonic_ns()-cand.received_ns)/1e6,3) if cand.received_ns else None)
        return offered

    def admit(self, q, cand):
        """Admission shared by all configured sources. Persist dedup and counters in one transaction."""
        # A hint never owns token binding, even when the token queue rejects it.
        if cand.image_ref:
            self.offer_image(cand)
        if q.full():
            self.incr('queue_dropped')
            emit('queue_full','WARNING',chain=cand.chain,source=cand.source,token=cand.token,mint=cand.token if cand.chain=='solana' else None)
            return False
        key = cand.source + ':' + (cand.event_key or cand.key)
        token = cand.chain + ':' + cand.token.lower()
        with self.lock, self.db:
            def count(name):
                self.db.execute("insert into counters(key,value) values(?,1) "
                                "on conflict(key) do update set value=value+1",(name,))
            count('feed_mints' if cand.chain == 'solana' else 'bsc_candidates')
            if not self.db.execute("insert or ignore into candidates values(?,?)",
                                   (key,int(time.time()))).rowcount:
                count('feed_duplicate')
                return False
            if not self.db.execute("insert or ignore into token_sources values(?,?,?)",
                                   (token,cand.source,cand.seen_ms)).rowcount:
                count('feed_duplicate')
                return False
            keys = ('token_first_'+cand.source, cand.source+'_emitted', cand.chain+'_admitted')
            for k in keys:
                count(k)
        try:
            q.put_nowait(replace(cand,queued_ns=time.monotonic_ns()))
        except queue.Full:
            # A retry can take the final slot while SQLite is syncing.
            with self.lock, self.db:
                self.db.execute("delete from candidates where source_key=?",(key,))
                self.db.execute("delete from token_sources where token_key=?",(token,))
                self.db.executemany("update counters set value=value-1 where key=?", [(k,) for k in keys])
                count('queue_dropped')
            emit('queue_full','WARNING',chain=cand.chain,source=cand.source,token=cand.token,mint=cand.token if cand.chain=='solana' else None)
            return False
        if self.logo_feed:
            meta = bool(cand.metadata_ref)
            cid = root(cand.metadata_ref if meta else cand.image_ref)
            if cid:
                offered = self.logo_feed.offer(cid, meta=meta)
                emit('logo_offer', chain=cand.chain, cid=cid, metadata=meta, offered=offered)
        return True


class Processor(f.Processor):
    def process(self, cand):
        start = time.monotonic_ns()
        cpu = time.thread_time_ns()
        self.meta_elapsed = None
        self.failure = None
        ok = False
        try:
            ok = super().process(cand)
            return ok
        except Exception as exc:
            self.failure = type(exc).__name__
            raise
        finally:
            self.store.incr('preheat_'+cand.chain+'_'+cand.source+('_ok' if ok else '_failed'))
            elapsed = (time.monotonic_ns()-start)/1e6
            work_cpu = (time.thread_time_ns()-cpu)/1e6
            delay = None if ok else f.retry_delay(self.args,cand.attempt+1,self.t.get('retryable',False))
            emit('preheat','INFO' if ok else 'WARNING',chain=cand.chain,source=cand.source,token=cand.token,mint=cand.token if cand.chain=='solana' else None,attempt=cand.attempt+1,
                 ok=ok,retry_s=delay,reason=self.failure,
                 queue_ms=round((start-cand.queued_ns)/1e6,3) if cand.queued_ns else None,
                 dispatch_ms=round((start-cand.received_ns)/1e6,3) if cand.received_ns and not cand.attempt else None,
                 worker_ms=round(elapsed,3),worker_cpu_ms=round(work_cpu,3),
                 ready_ms=self.t.get('ready_ms'),meta_ms=self.meta_elapsed,
                 image_stage_ms=round(elapsed-self.meta_elapsed,3) if self.meta_elapsed is not None and self.t.get('image_cid') else None,
                 pin_ms=self.t.get('pin_ms'),pin_pending=self.t.get('pin_pending'),meta_pin_pending=self.t.get('meta_pin_pending'),
                 meta_via=self.t.get('meta_via'),image_via=self.t.get('image_via'),
                 meta_cid=self.t.get('meta_cid'),image_cid=self.t.get('image_cid'))

    def fetch_image_url(self, ref):
        return bsc.four_image(ref, self.args.fetch_timeout)

    def finish(self,cand,key,status,**kwargs):
        self.store.incr(cand.chain+'_'+status)
        if status != 'ok':
            self.failure = 'image_failed' if self.t.get('image_cid') else 'metadata_failed'
        return super().finish(cand,key,status,**kwargs)

    def fetch_metadata(self, cand):
        start = time.monotonic_ns()
        try:
            return self.verified_ref(cand)
        finally:
            self.meta_elapsed = round((time.monotonic_ns()-start)/1e6,3)

    def process_cid_path_image(self, cand, key, cid, ref, prior):
        # A cached root, or a successful sibling, is not evidence of a local file.
        normalized = f.image_path_ref(ref)
        if not normalized:
            self.finish(cand, key, "failed", cid=cid, error="unsupported_path")
            return False
        api = self.args.ipfs_api
        self.t["image_via"] = "unixfs_path"
        try:
            dirs, child = f.resolve_image_path(self.args.accelerator_socket, api, normalized)
            limit = int(os.getenv("IMAGE_PREFETCH_MB", "4")) << 20
            if not 1 << 20 <= limit <= 16 << 20:
                raise ValueError("image budget")
            # Use the existing leaf/file warming and pin path; never recursively
            # pin an entire directory of unrelated siblings.
            pin_query = urllib.parse.urlencode(dict(arg=child, recursive="true", offline="true"))
            # A completed early transfer is not necessarily pinned yet.
            # Ask Kubo to traverse the file offline before starting another race.
            pinned = False
            if f.ipfs_block_size(api, child) is not None:
                try:
                    f.ipfs_api(api, "pin/add?" + pin_query, data=b"", timeout=4)
                    pinned = True
                except (OSError, ValueError):
                    pass
            if not pinned:
                w = self.warm_cid(child, "", timeout=self.args.race_timeout, max_bytes=limit)
                self.t.update(image_ms=w.fetch_ms, pin_ms=w.pin_ms, image_winner=w.winner)
                pinned = w.ok
            arg = "/ipfs/" + cid + urllib.parse.unquote(path, errors="strict")
            query = urllib.parse.urlencode(dict(arg=arg, offline="true", length=limit+1))
            target = "/api/v0/cat?" + query
            if api.startswith("unix://"):
                body = f.unix_post(api[7:], target, b"", {}, 5, limit)
            else:
                req = urllib.request.Request(api.rstrip("/") + target, data=b"", method="POST")
                with urllib.request.urlopen(req, timeout=5) as response:
                    body = response.read(limit+1)
            parsed = f.decode_cid(child)
            if (len(body) > limit or not f.looks_like_image(body[:f.MAX_IMAGE_BYTES])
                    or (parsed[0] == f.CODEC_RAW and not f.verify_block(parsed, body))):
                self.finish(cand,key,"failed",cid=cid,error="invalid_path_image",source_url=normalized)
                return False
            # The first recursive pin can fail before direct writeback finishes.
            # Only retry after an offline read proved the complete path exists.
            if not pinned:
                f.ipfs_api(api, "pin/add?" + pin_query, data=b"", timeout=4)
            for directory in dirs:
                query = urllib.parse.urlencode(dict(arg=directory, recursive="false", offline="true"))
                f.ipfs_api(api, "pin/add?" + query, data=b"", timeout=4)
        except Exception as exc:
            self.t["retryable"] = True
            self.finish(cand,key,"failed",cid=cid,error="path_"+type(exc).__name__,source_url=normalized)
            return False
        self.store.incr("unixfs_path_ready")
        self.finish(cand,key,"ok",cid=cid,nbytes=len(body),source_url=normalized)
        return True

    def verified_ref(self, cand):
        ref = super().fetch_metadata(cand)
        path = f.image_path_ref(ref)
        if path:
            return path
        img = root(ref)
        if not img:
            raise ValueError('unsupported image root')
        return 'ipfs://' + img


class Source(f.PumpPortalWSSource):
    default_source_name = 'pumpdev'

    def feed_fields(self):
        fields = dict(chain='solana', source=self.source_name)
        endpoint = f.endpoint_authority(self.wss_url)
        if endpoint:
            fields['endpoint'] = endpoint
        return fields

    def run(self):
        while True:
            try:
                asyncio.run(self.listen())
                self.last_error = 'disconnected'
            except Exception as exc:
                self.last_error = type(exc).__name__
            self.store.incr('solana_ws_errors')
            emit('feed_reconnect','WARNING',reason=self.last_error,retry_s=3,
                 status='reconnecting',**self.feed_fields())
            time.sleep(3)

    async def listen(self):
        async with websockets.connect(self.wss_url, open_timeout=10, max_size=2<<20) as ws:
            await ws.send(json.dumps({'method':'subscribeNewToken'}))
            self.store.incr('feed_connected')
            self.store.incr('feed_connections_solana_' + self.source_name)
            emit('feed_connected',status='connected',**self.feed_fields())
            self.last_error = ''
            async for raw in ws:
                received = time.monotonic_ns()
                now = f.now_ms()
                try:
                    event = json.loads(raw)
                    parsed = parse(event)
                except (ValueError, TypeError, RecursionError):
                    self.store.incr('feed_bad')
                    continue
                parse_us = (time.monotonic_ns()-received)//1000
                if not parsed:
                    continue
                mint, meta = parsed
                self.store.incr('feed_events_solana_' + self.source_name)
                image = f.event_image(event['data'] if isinstance(event.get('data'),dict) else event)
                c = f.Candidate(self.source_name,'solana',mint,mint,'',image_ref=image,
                                metadata_ref='ipfs://'+meta if meta else '', upstream_gateway=f.PUMP_GATEWAY,
                                seen_ms=now,received_ns=received)
                if not meta:
                    if image:
                        self.store.offer_image(c)
                    self.store.incr('feed_mints')
                    self.store.incr('feed_unsupported')
                    emit('unsupported_metadata','DEBUG',mint=mint)
                    continue
                offered = bool(self.early and self.early.offer(meta))
                early_ms = round((time.monotonic_ns()-received)/1e6,3)
                accepted = self.store.admit(self.q,c)
                emit('ingress',chain='solana',source=self.source_name,token=mint,mint=mint,accepted=accepted,parse_us=parse_us,early_offered=offered,early_ms=early_ms,queue=self.q.qsize())
        await asyncio.sleep(3)


class SolanaLogsSource(f.SolanaLogsWSSource):
    def feed_fields(self):
        fields = dict(chain='solana', source=self.name)
        endpoint = f.endpoint_authority(self.wss_url)
        if endpoint:
            fields['endpoint'] = endpoint
        return fields

    def connected(self):
        self.store.incr('feed_connected')
        self.store.incr('feed_connections_solana_' + self.name)
        emit('feed_connected', status='connected', **self.feed_fields())

    def run(self):
        while True:
            try:
                asyncio.run(self.listen())
                self.last_error = 'disconnected'
            except Exception as exc:
                self.last_error = type(exc).__name__
            self.store.incr(self.name + '_errors')
            emit('feed_reconnect', 'WARNING', reason=self.last_error, retry_s=3,
                 status='reconnecting', **self.feed_fields())
            time.sleep(3)


def startup_sources(sources):
    rows = [f.describe_source(src) for src in sources]
    emit('feed_sources', count=len(rows), sources=rows)


def heartbeat(args,store,q):
    prev = time.process_time()
    wall = time.monotonic()
    while True:
        now = time.monotonic()
        cpu = time.process_time()
        snap = store.snapshot()
        counts = snap['counters']
        emit('heartbeat',bsc_admitted=counts.get('bsc_admitted',0),bsc_ok=counts.get('bsc_ok',0),
             solana_admitted=counts.get('solana_admitted',0),solana_ok=counts.get('solana_ok',0),queue=q.qsize(),images=snap['images'],mints=counts.get('feed_mints',0),
             unsupported=counts.get('feed_unsupported',0),dropped=counts.get('queue_dropped',0),
             retries=counts.get('retries_scheduled',0),errors=counts.get('worker_errors',0),
             cpu_cores=round((cpu-prev)/(now-wall),4) if now-wall>=1 else None)
        prev,wall = cpu,now
        time.sleep(30)


class SanitizedWarnings(logging.Handler):
    def emit(self, record):
        # Do not include remote exception text, response bodies, or complete URIs.
        emit('runtime_warning','ERROR' if record.levelno>=40 else 'WARNING',
             location=f'{record.module}:{record.lineno}',
             reason=record.exc_info[0].__name__ if record.exc_info else 'warning')


def bsc_sources(args, q, store):
    early = f.EarlyRoots(args.accelerator_socket, args.ipfs_api, source="bsc")
    return bsc.sources(args,q,store,early,root)


if __name__ == '__main__':
    logging.basicConfig(level=logging.WARNING,handlers=[SanitizedWarnings()])
    f.heartbeat = heartbeat
    f.Store = FieldStore
    f.Processor = Processor
    f.PumpPortalWSSource = Source
    f.SolanaLogsWSSource = SolanaLogsSource
    f.source_startup = startup_sources
    pump_ws = os.getenv('PUMPPORTAL_WS', 'wss://pumpdev.io/ws')
    sys.argv = ['fetchd','--early-ws-roots','--bsc-lookback','16','--no-enable-robinhood',
                '--no-solana-chord-poll','--pumpportal-ws',pump_ws,
                '--queue-size','96','--workers','4','--pin-wait','8',
                '--pin-rescue-wait','2','--race-timeout','7','--retry-fast','1,4',
                '--retry-max','1','--ipfs-fallback-gateways','https://ipfs.filebase.io']
    active = os.getenv('ENABLE_FEED','1') == '1'
    if not active or os.getenv('ENABLE_SOLANA','1') != '1':
        sys.argv.extend(['--no-enable-solana','--pumpportal-ws',''])
    enabled = active and os.getenv('ENABLE_BSC') == '1'
    flap = enabled and os.getenv('ENABLE_FLAP','1') == '1'
    sys.argv.extend(['--enable-bsc' if enabled else '--no-enable-bsc',
                     '--shrine-bnb-ws', f.SHRINE_BNB_WS if enabled and os.getenv('ENABLE_SHRINE')=='1' else ''])
    if not flap:
        sys.argv.extend(['--bsc-wss',''])
    if not enabled:
        sys.argv.append('--no-enable-fourmeme')
    f.main(bsc_factory=bsc_sources)

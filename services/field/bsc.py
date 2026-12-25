"""BSC inputs for the field service. No chain-provided HTTP targets."""
import asyncio
import http.client
import json
import os
import re
import threading
import time
from dataclasses import replace

import websockets
import fetchd as f
from telemetry import emit

ADDRESS = re.compile(r'0x[0-9a-fA-F]{40}')
STATIC = 'https://static.four.meme/'
NEWBLOCK_EVENTS = 'http://127.0.0.1:16061/events'
FLAP_FILTER = {'address': f.FLAP_PORTAL, 'topics': [f.FLAP_TOPIC0]}


def ws_urls(raw):
    out = []
    for url in (raw or '').split(','):
        url = url.strip()
        if url and url not in out:
            out.append(url)
    return out


def flap_log(ev):
    if not isinstance(ev, dict) or ev.get('removed'):
        return
    topics = ev.get('topics')
    if (str(ev.get('address')).lower() != f.FLAP_PORTAL.lower()
            or not isinstance(topics, list) or not topics or topics[0] != f.FLAP_TOPIC0):
        return
    data = ev.get('data')
    if not isinstance(data, str) or not re.fullmatch(r'0x(?:[0-9a-fA-F]{64}){7,1024}', data):
        return
    return f.flap_candidate_from_log(ev)


def four_rows(data):
    rows = data.get('data')
    if isinstance(rows, dict):
        rows = rows.get('list') or rows.get('records') or []
    if not isinstance(rows, list):
        raise ValueError('invalid list')
    for row in rows[:20]:
        if not isinstance(row, dict):
            continue
        addr = row.get('address') or row.get('tokenAddress')
        ref = row.get('imgUrl') or row.get('image') or row.get('logo') or row.get('img')
        if isinstance(addr, str) and isinstance(ref, str):
            if ref.startswith('/') and not ref.startswith('//'):
                ref = STATIC + ref[1:]
            yield f.Signal('fourmeme','bsc',addr,addr,'',image_ref=ref)


def static_path(ref):
    if not ref.startswith(STATIC):
        return ''
    path = ref[len(STATIC):]
    if not re.fullmatch(r'[a-zA-Z0-9_./-]{1,512}', path) or '..' in path or path.startswith('/'):
        return ''
    return '/' + path


def four_image(ref, timeout):
    path = static_path(ref)
    if not path:
        raise ValueError('unsupported CDN path')
    conn = http.client.HTTPSConnection('static.four.meme', timeout=timeout)
    try:
        conn.request('GET', path, headers=f.UA)
        res = conn.getresponse()
        data = res.read(f.MAX_IMAGE_BYTES + 1)
        if len(data) > f.MAX_IMAGE_BYTES or not f.looks_like_image(data):
            return f.FetchResult(0, b'', 0, 'invalid_image')
        return f.FetchResult(res.status, data, 0)
    finally:
        conn.close()


class Feed(threading.Thread):
    def __init__(self, name, args, q, store, root, endpoint=''):
        super().__init__(daemon=True, name=name)
        self.args, self.q, self.store = args, q, store
        self.root = root
        self.endpoint = endpoint
        transport = 'rpc_poll' if name == 'bsc-flap-rpc' else 'poll' if name == 'fourmeme' else 'websocket'
        shapes = [(f.KIND_TOKEN_EVENT, f.TRUST_CONFIRMED)]
        if name == 'shrine-bnb':
            shapes.append((f.KIND_IMAGE, f.TRUST_HINT))
        self.source_spec = f.SourceSpec('bsc', transport, tuple(shapes))
        if name.startswith(('bsc-flap', 'ab-flap')):
            self.signal_sources = ('bsc-flap',)
        self.last_error = ''
        self.cursor = None
        self.backoff = 2
        self.stall_timeout = float(os.getenv('INTAKE_BSC_FLAP_STALL_SECONDS', '120'))

    def endpoint_url(self):
        if self.endpoint:
            return self.endpoint
        if self.name == 'shrine-bnb':
            return self.args.shrine_bnb_ws
        if self.name == 'bsc-flap-rpc':
            return self.args.bsc_rpc
        if self.name == 'fourmeme':
            return 'https://four.meme/meme-api/v1'
        return ''

    def feed_fields(self):
        fields = dict(chain='bsc', source=self.name)
        endpoint = f.endpoint_authority(self.endpoint_url())
        if endpoint:
            fields['endpoint'] = endpoint
        return fields

    def connected(self):
        self.last_error = ''
        self.backoff = 2
        self.store.incr(self.name+'_connected')
        self.store.incr('feed_connections_bsc_'+self.name)
        emit('feed_connected', status='connected', **self.feed_fields())

    def admit(self, cand):
        if not cand or not ADDRESS.fullmatch(cand.token) or not int(cand.token, 16):
            return
        token = cand.token.lower()
        self.store.incr('feed_events_bsc_'+self.name)
        received = time.monotonic_ns()
        seen = f.now_ms()
        meta = bool(cand.metadata_ref)
        ref = cand.metadata_ref or cand.image_ref
        cid = self.root(ref)
        path = f.image_path_ref(ref) if not cid and not meta else ""
        if not cid and not path and not (cand.source == 'fourmeme' and static_path(ref)):
            self.store.incr('bsc_unsupported')
            return
        value = 'ipfs://'+cid if cid else (path or ref)
        c = replace(cand, token=token, key=token, event_key=token, seen_ms=seen,
                    symbol='', received_ns=received, metadata_ref=value if meta else '',
                    image_ref=f.image_hint(cand.image_ref) if meta else value)
        result = self.store.admission(self.q,c)
        if result.accepted:
            emit('ingress',chain='bsc',source=c.source,token=token,accepted=True,
                 early_offered=result.metadata_hint_offered,queue=self.q.qsize())

    def on_log(self, ev):
        try:
            self.admit(flap_log(ev))
        except (TypeError, ValueError, OverflowError):
            self.store.incr('bsc_bad_log')

    def poll(self):
        def rpc(method, params):
            return f.bsc_rpc(self.args.bsc_rpc,method,params,timeout=8)
        if int(rpc('eth_chainId', []),16) != 56:
            raise ValueError('wrong chain')
        self.connected()
        while True:
            head = int(rpc('eth_blockNumber',[]),16)
            low = max(0, head-self.args.bsc_lookback) if self.cursor is None else self.cursor
            if low <= head:
                high = min(head,low+499)
                rows = rpc('eth_getLogs',[dict(FLAP_FILTER,fromBlock=hex(low),toBlock=hex(high))])
                for ev in rows:
                    self.on_log(ev)
                self.cursor = high+1
            time.sleep(2)

    async def listen(self):
        shrine = self.name == 'shrine-bnb'
        url = self.args.shrine_bnb_ws if shrine else (self.endpoint or self.args.bsc_wss)
        async with websockets.connect(url, open_timeout=10, max_size=2<<20) as ws:
            if not shrine:
                async def call(i,method,params):
                    await ws.send(json.dumps(dict(jsonrpc='2.0',id=i,method=method,params=params)))
                    msg = json.loads(await asyncio.wait_for(ws.recv(),10))
                    if msg.get('id') != i or not msg.get('result'):
                        raise ValueError('RPC rejected')
                    return msg['result']
                if int(await call(1,'eth_chainId',[]),16) != 56:
                    raise ValueError('wrong chain')
                sub = await call(2,'eth_subscribe',['logs',FLAP_FILTER])
            self.connected()
            last_event = time.monotonic()
            while True:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=min(5, max(.1, self.stall_timeout/2)))
                except asyncio.TimeoutError:
                    if not shrine and time.monotonic()-last_event >= self.stall_timeout:
                        raise TimeoutError('subscription stalled')
                    continue
                msg = json.loads(raw)
                if shrine:
                    self.admit(f.shrine_candidate(msg, allow_hint=True))
                elif msg.get('method') == 'eth_subscription':
                    params = msg.get('params') or {}
                    if params.get('subscription') == sub:
                        last_event = time.monotonic()
                        self.on_log(params.get('result'))

    def four(self):
        while True:
            conn = http.client.HTTPSConnection('four.meme',timeout=8)
            try:
                body = dict(type='NEW',listType='NOR',pageIndex=1,pageSize=20,status='ALL',sort='DESC')
                conn.request('POST','/meme-api/v1/public/token/search',json.dumps(body),
                             {'Content-Type':'application/json',**f.UA})
                res = conn.getresponse()
                if res.status in (401,403,429):
                    self.last_error = 'http_'+str(res.status)
                    self.store.incr('fourmeme_blocked')
                    emit('feed_blocked','WARNING',chain='bsc',source=self.name,status=res.status)
                    return
                if res.status != 200:
                    raise ValueError('four response')
                rows = list(four_rows(json.loads(res.read(2<<20))))
            finally:
                conn.close()
            if self.last_error or not getattr(self,'started_feed',False):
                self.connected()
                self.started_feed = True
            for c in reversed(rows):
                self.admit(c)
            time.sleep(15)

    def run(self):
        while True:
            try:
                if self.name == 'fourmeme':
                    return self.four()
                if self.name == 'bsc-flap-rpc':
                    self.poll()
                else:
                    asyncio.run(self.listen())
                self.last_error = 'disconnected'
            except Exception as exc:
                self.last_error = type(exc).__name__
            self.store.incr(self.name+'_errors')
            emit('feed_reconnect','WARNING',reason=self.last_error,retry_s=self.backoff,
                 status='reconnecting',**self.feed_fields())
            time.sleep(self.backoff)
            self.backoff = min(60, self.backoff*2)


def sources(args,q,store,early,root):
    if early and store is not None:
        store.register_metadata_prewarmer('bsc', early)
    feeds = []
    if os.getenv('INTAKE_BSC_FLAP_ENABLED','1') == '1':
        urls = ws_urls(args.bsc_wss)
        if urls:
            for i, url in enumerate(urls):
                name = 'bsc-flap-ws' if i == 0 else f'bsc-flap-ws-{i+1}'
                feeds.append(Feed(name,args,q,store,root,endpoint=url))
        else:
            feeds.append(Feed('bsc-flap-rpc',args,q,store,root))
    if args.shrine_bnb_ws:
        feeds.append(Feed('shrine-bnb',args,q,store,root))
    if args.enable_fourmeme:
        feeds.append(Feed('fourmeme',args,q,store,root))
    if os.getenv('INTAKE_BSC_NEWBLOCK_ENABLED') == '1':
        feeds.append(f.SignalStreamSource(q, store, os.getenv('BSC_NEWBLOCK_EVENTS', NEWBLOCK_EVENTS),
                                          name='bsc-newblock', chain='bsc'))
    return feeds

"""Field release accepts only supported IPFS roots from a fixed public feed."""
import asyncio
import json
import os
import re
import sys
import time
import websockets
import fetchd as f


def root(ref):
    if not isinstance(ref, str) or len(ref) > 4096:
        return ''
    cid, path = f.split_ipfs_ref(ref.split('?',1)[0].split('#',1)[0])
    if not cid or path or len(cid) > 100:
        return ''
    parsed = f.decode_cid(cid)
    if not parsed or parsed[0] not in (85,112) or parsed[1] != 18 or len(parsed[2]) != 32:
        return ''
    return cid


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


class Processor(f.Processor):
    def fetch_metadata(self, cand):
        img = root(super().fetch_metadata(cand))
        if not img:
            raise ValueError('unsupported image root')
        return 'ipfs://' + img


class Source(f.PumpPortalWSSource):
    async def listen(self):
        async with websockets.connect(self.wss_url, open_timeout=10, max_size=2<<20) as ws:
            await ws.send(json.dumps({'method':'subscribeNewToken'}))
            self.store.incr('feed_connected')
            self.last_error = ''
            async for raw in ws:
                now = f.now_ms()
                try:
                    parsed = parse(json.loads(raw))
                except (ValueError, TypeError, RecursionError):
                    self.store.incr('feed_bad')
                    continue
                if not parsed:
                    continue
                mint, meta = parsed
                self.store.incr('feed_mints')
                if not meta:
                    self.store.incr('feed_unsupported')
                    continue
                if self.early:
                    self.early.offer(meta)
                c = f.Candidate('pumpdev','solana',mint,mint,'',metadata_ref='ipfs://'+meta,seen_ms=now)
                f.emit_candidate(self.q,self.store,'pumpdev',c)
        await asyncio.sleep(3)


if __name__ == '__main__':
    f.Processor = Processor
    f.PumpPortalWSSource = Source
    sys.argv = ['fetchd','--early-ws-roots','--no-enable-bsc','--no-enable-robinhood',
                '--no-solana-chord-poll','--pumpportal-ws','wss://pumpdev.io/ws',
                '--queue-size','96','--workers','4','--pin-wait','8',
                '--pin-rescue-wait','2','--race-timeout','7','--retry-fast','1,4',
                '--retry-max','1','--ipfs-fallback-gateways','https://ipfs.filebase.io']
    if os.getenv('ENABLE_FEED') != '1':
        sys.argv.append('--no-enable-solana')
    f.main()

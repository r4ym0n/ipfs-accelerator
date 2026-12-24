"""Processed Solana feed. Count ALL unique creates, including non-IPFS, at the field gateway."""
import asyncio
import concurrent.futures as cf
import json
import os
from pathlib import Path
import sys
import threading
import time
root = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(root/"services"/"fetchd"/"src"))
sys.path.extend(str(root/'research'/'rounds'/p) for p in ('r70','r128','r96','r137'))
import chain128
from race import fetch
from score import distribution

events = {}
lock = threading.Lock()
gw = 'http://127.0.0.1:' + str(int(os.environ.get('GATEWAY_PORT','8080')))


def request(event):
    t = event['t0']
    x = dict(mint=event['token'],t=t,uri=event['uri_kind'],meta=event['meta'],ms=None)
    try:
        if event['meta']:
            im,x['meta_sha'],_,x['meta_state'] = fetch(gw,event['meta'],True,t+10)
            x['image'] = im
            _,x['logo_sha'],x['bytes'],x['logo_state'] = fetch(gw,im,False,t+10)
            ms = (time.time()-t)*1000
            if ms <= 10000:
                x['ms'] = round(ms,3)
    except Exception as exc:
        x['error'] = type(exc).__name__
    with lock:
        events[event['token']] = x
        print(json.dumps(x),flush=True)


def emit(**r):
    if 'token' in r and r['token'] not in events:
        events[r['token']] = None
        pool.submit(request,r)


if __name__=='__main__':
    with cf.ThreadPoolExecutor(10) as pool:
        chain128.emit = emit
        asyncio.run(chain128.run(int(sys.argv[1]),'api.mainnet.solana.com'))
    if not events or None in events.values():
        raise RuntimeError('no events or incomplete')
    for label in ('all','root','http'):
        results = [x['ms'] if x['ms'] is not None else float('inf') for x in events.values()
                   if label=='all' or x['uri']==label]
        print(json.dumps({label:distribution(results)}))

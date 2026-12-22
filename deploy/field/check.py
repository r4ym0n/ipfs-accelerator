#!/usr/bin/env python3
"""Host-side smoke test. Read one already preheated event, not a cold benchmark."""
import hashlib
import http.client
from settings import endpoint
import json
import os
import re
import sys
import time


def get(port, path, status=200):
    conn = http.client.HTTPConnection(port, timeout=8)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        body = resp.read(6*1024*1024+1)
        if resp.status != status or len(body)>6*1024*1024 or resp.length not in (0,None):
            raise RuntimeError((resp.status, status, len(body)))
        return body, resp.getheader("X-Accelerator-Flight")
    finally:
        conn.close()


def check(mint):
    api = '127.0.0.1:'+str(int(os.getenv('API_PORT','18711')))
    gw = endpoint(os.getenv('KUBO_GATEWAY', os.getenv('IPFS_GATEWAY','http://127.0.0.1:8080')))[7:]
    if re.fullmatch('0x[0-9a-fA-F]{40}',mint):
        mint, chain = mint.lower(), 'bsc'
    elif re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint):
        chain = 'solana'
    else:
        raise ValueError('invalid token')
    record = json.loads(get(api,'/tokens/'+chain+'/'+mint)[0])
    if record['token'] != mint or record['status'] != 'ok':
        raise ValueError('not ready')
    t = time.monotonic()
    meta, mstate = None, None
    logo = record['cid']
    if record.get('meta_cid'):
        meta,mstate = get(gw,'/ipfs/'+record['meta_cid'])
        ref = json.loads(meta)['image'].split('?')[0].split('#')[0]
        expected = ref.split('/ipfs/')[-1].removeprefix('ipfs://')
        if not logo or logo != expected:
            raise ValueError('image link mismatch')
    elif chain != 'bsc' or record.get('first_source') != 'fourmeme':
        raise ValueError('missing metadata')
    image,istate = get(gw,'/ipfs/'+logo)
    if not image:
        raise ValueError('empty image')
    print(json.dumps(dict(chain=chain,token=mint,mint=mint if chain=="solana" else None,meta=record['meta_cid'],image=logo,states=[mstate,istate],
                          ms=round((time.monotonic()-t)*1000,2),bytes=len(image),
                          meta_sha=hashlib.sha256(meta).hexdigest() if meta else None,logo_sha=hashlib.sha256(image).hexdigest())))


if __name__ == '__main__':
    check(sys.argv[1])

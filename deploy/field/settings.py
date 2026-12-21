"""Linux host networking. Require separate loopback endpoints."""
import ipaddress
import os
import re
import socket
import json
import http.client


def endpoint(value):
    m = re.fullmatch(r'http://(localhost|[0-9.]+):([0-9]{1,5})/?', value)
    if not m:
        raise ValueError('expected http://127.0.0.1:port')
    addr = ipaddress.IPv4Address('127.0.0.1' if m[1] == 'localhost' else m[1])
    if not addr.is_loopback or not 0 < int(m[2]) <= 65535:
        raise ValueError('expected loopback')
    return f'http://{addr}:{int(m[2])}'


def config():
    api = endpoint(os.environ['IPFS_API'])
    gate = endpoint(os.environ['IPFS_GATEWAY'])
    port = int(os.getenv('API_PORT','18711'))
    if not 1024 <= port <= 65535 or len({api,gate,f'http://127.0.0.1:{port}'}) != 3:
        raise ValueError('ports')
    for flag in ('ENABLE_FEED','ENABLE_ADS','IPFS_BOOTSTRAP_PERSIST'):
        if os.getenv(flag,'0') not in ('0','1'):
            raise ValueError(flag)
    return api,gate,port


def probe(api, gate):
    c = http.client.HTTPConnection(api[7:],timeout=1.5)
    try:
        c.request('POST','/api/v0/id',body=b'')
        r = c.getresponse()
        if r.status != 200 or not json.loads(r.read(1<<20)).get('ID'):
            raise ValueError('ipfs_api')
    finally:
        c.close()
    host,port = gate[7:].split(':')
    with socket.create_connection((host,int(port)),timeout=1.5):
        pass

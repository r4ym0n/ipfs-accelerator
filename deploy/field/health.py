import http.client
import json
import socket
import fetchd

def check():
    conn = http.client.HTTPConnection('127.0.0.1',8711,timeout=1)
    conn.request('GET','/health')
    r = conn.getresponse()
    if r.status != 200 or not json.loads(r.read())['ok']:
        raise RuntimeError('fetchd')
    conn.close()
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(1)
        sock.connect('/run/acc/engine.sock')
    fetchd.ipfs_api('unix:///run/acc/kubo.sock','id',data=b'',timeout=1)
    conn = http.client.HTTPConnection('127.0.0.1',8080,timeout=1)
    conn.request('GET','/api/v0/id')
    if conn.getresponse().status != 404:
        raise RuntimeError('gateway isolation')
    conn.close()


if __name__ == '__main__':
    check()

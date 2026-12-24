import os
import http.client
import json
import socket
from settings import config, control_plane_health_ports, probe


def check():
    api,gate,port = config()
    probe(api,gate)
    for control_port in control_plane_health_ports(port):
        conn = http.client.HTTPConnection('127.0.0.1',control_port,timeout=1)
        try:
            conn.request('GET','/health')
            r = conn.getresponse()
            if r.status != 200 or not json.loads(r.read())['ok']:
                raise RuntimeError('controlplane')
        finally:
            conn.close()
    if os.getenv('ENABLE_GATEWAY') == '1':
        with socket.socket(socket.AF_UNIX) as worker:
            worker.settimeout(1)
            worker.connect('/run/acc/unified.sock')
        with socket.create_connection(('127.0.0.1',int(os.getenv('GATEWAY_PORT','18080'))),timeout=1):
            pass
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(1)
        sock.connect('/run/acc/engine.sock')


if __name__ == '__main__':
    check()

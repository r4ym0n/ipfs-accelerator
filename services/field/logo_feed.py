"""Nonblocking, bounded delivery of accepted root CIDs to the loopback sidecar."""
import http.client
import json
import os
import re
import threading
import socket
import time

class LocalConnection(http.client.HTTPConnection):
    def connect(self):
        self.sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(os.environ['UNIFIED_SOCKET'])

class LogoFeed:
    def __init__(self, port):
        self.port = int(port)
        if not 1 <= self.port <= 65535:
            raise ValueError('LOGO_PORT')
        self.active = set()
        self.lock = threading.Lock()

    def offer(self, cid, meta=True):
        if not isinstance(cid, str) or not re.fullmatch(r'Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{58}', cid):
            return False
        path = ('/metadata/' if meta else '/logo/') + cid
        with self.lock:
            if path in self.active or len(self.active) >= 4:
                return False
            self.active.add(path)
        try:
            threading.Thread(target=self._send, args=(path,),daemon=True).start()
        except RuntimeError:
            with self.lock:
                self.active.discard(path)
            return False
        return True

    def _send(self,path):
        t=time.monotonic()
        conn=(LocalConnection('unix',timeout=5.5) if os.getenv('UNIFIED_SOCKET') else
              http.client.HTTPConnection('127.0.0.1',self.port,timeout=5.5))
        try:
            conn.request('GET',path)
            with conn.getresponse() as r:
                r.read((1<<20)+1)
                status=r.status
        except (OSError,http.client.HTTPException) as exc:
            status=type(exc).__name__
        finally:
            conn.close()
            with self.lock:
                self.active.discard(path)
        _,kind,cid=path.split('/')
        print(json.dumps(dict(event='logo_feed',kind=kind,cid=cid,status=status,
                              ms=round((time.monotonic()-t)*1000,2))),flush=True)

def configured():
    if os.getenv('UNIFIED_SOCKET'):
        return LogoFeed(30900) if os.getenv('ACQ_LOGO_PREWARM_ENABLED')=='1' else None
    if os.getenv('ACQ_LOGO_PREWARM_ENABLED','0')=='1' and os.getenv('LOGO_METADATA','0')=='1':
        return LogoFeed(os.getenv('LOGO_PORT','30900'))
    return None

"""Cold-node A/B for parallel IPNI image hints. Requires Docker and bin/acceleratord."""
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'fetchd' / 'src'))
import fetchd

META = 'bafybeifomigril3ppf7yutr5dm4jfma7zo76l4giieqfgqrcxurmlormp4'
IMAGE = 'QmVTTp8rzyf89iL96jA3g5drRc3u9xeLB46rWCWKx6219D'
BIN = os.environ.get('ACCELERATOR_BIN', str(ROOT / 'bin' / 'acceleratord'))
IMAGE_NAME = os.environ.get('KUBO_IMAGE', 'ipfs/kubo:v0.39.0')


def run(cmd, **kw):
    return subprocess.run(cmd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, **kw)


def wait_tcp(port, timeout=15):
    import socket
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=.3):
                return
        except OSError:
            time.sleep(.15)
    raise TimeoutError('port')


def wait_api(port):
    import urllib.request
    end = time.monotonic() + 15
    while time.monotonic() < end:
        try:
            req = urllib.request.Request(f'http://127.0.0.1:{port}/api/v0/id', data=b'')
            with urllib.request.urlopen(req, timeout=1) as r:
                if r.status == 200:
                    return
        except Exception:
            time.sleep(.2)
    raise TimeoutError('kubo api')


def warm(sock, api, cid, limit):
    start = time.monotonic()
    out = {'cid': cid}
    try:
        result = fetchd.direct_warm(sock, api, cid, limit, 6, 'ipni')
        out.update(ok=True, ms=result.ms)
    except Exception as e:
        out.update(ok=False, error=type(e).__name__)
    out['end'] = time.monotonic()
    return out


def trial(arm, port):
    name = f'r243-{arm}-{port}'
    sock = f'/tmp/r243-{port}.sock'
    api = f'http://127.0.0.1:{port}'
    subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        os.unlink(sock)
    except FileNotFoundError:
        pass
    run(['docker', 'run', '-d', '--rm', '--name', name,
         '-p', f'127.0.0.1:{port}:5001', IMAGE_NAME]).stdout.strip()
    proc = None
    try:
        wait_api(port)
        proc = subprocess.Popen([BIN, '-socket', sock, '-kubo', api],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        end = time.monotonic() + 5
        while not os.path.exists(sock) and time.monotonic() < end:
            time.sleep(.05)
        if not os.path.exists(sock):
            raise TimeoutError('engine socket')
        time.sleep(2)  # let the long-running peer maintenance connect before timing
        t0 = time.monotonic()
        if arm == 'control':
            meta = warm(sock, api, META, fetchd.MAX_META_BYTES)
            image = warm(sock, api, IMAGE, fetchd.MAX_IMAGE_BYTES)
            total = time.monotonic() - t0
        else:
            rows = {}
            def one(label, cid, limit):
                rows[label] = warm(sock, api, cid, limit)
            threads = [
                threading.Thread(target=one, args=('meta', META, fetchd.MAX_META_BYTES)),
                threading.Thread(target=one, args=('image', IMAGE, fetchd.MAX_IMAGE_BYTES)),
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            meta, image = rows['meta'], rows['image']
            total = time.monotonic() - t0
        return dict(arm=arm, port=port, total_ms=round(total * 1000, 3),
                    meta=meta, image=image, both_ok=bool(meta.get('ok') and image.get('ok')))
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
        subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            os.unlink(sock)
        except FileNotFoundError:
            pass


def main():
    base = 45101
    order = ['parallel', 'control', 'control', 'parallel']
    rows = []
    for i, arm in enumerate(order):
        row = trial(arm, base + i)
        rows.append(row)
        print(json.dumps(row, sort_keys=True), flush=True)
    print(json.dumps({'kind': 'summary', 'rows': rows}, sort_keys=True))


if __name__ == '__main__':
    main()

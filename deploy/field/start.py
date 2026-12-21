import os
from pathlib import Path
import signal
import subprocess
import sys
import time

stopping = False


def stop(*args):
    global stopping
    stopping = True


def run():
    os.umask(0o077)
    os.environ.update(IPFS_API='unix:///run/acc/kubo.sock',IPFS_GATEWAY='http://127.0.0.1:8080',
                      ACCELERATOR_SOCKET='/run/acc/engine.sock',STATE_DB='/data/state.sqlite')
    signal.signal(signal.SIGTERM,stop)
    signal.signal(signal.SIGINT,stop)
    children = []
    commands = [['/app/gateway'], ['/app/acceleratord','-socket',os.environ['ACCELERATOR_SOCKET'],
                '-kubo',os.environ['IPFS_API']], [sys.executable,'service.py']]
    try:
        for cmd in commands:
            children.append(subprocess.Popen(cmd))
        ads = None
        if os.getenv('ENABLE_ADS') == '1':
            ads = subprocess.Popen([sys.executable,'ads.py'])
        while not stopping:
            for p in children:
                if p.poll() is not None:
                    print('essential process exited',p.args[-1],p.returncode,flush=True)
                    return 1
            if ads and ads.poll() is not None:
                print('optional advertisement worker stopped',ads.returncode,flush=True)
                ads = None
            time.sleep(.5)
        return 0
    finally:
        if 'ads' in locals() and ads:
            children.append(ads)
        for child in reversed(children):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(6)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


if __name__ == '__main__':
    sys.exit(run())

"""Start both executables with no feeds and an isolated, disposable Kubo."""
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.request
from channels import process

root=Path(__file__).resolve().parents[2]
os.umask(0o077)
os.environ["RELAY_LAB_NATIVE"]="1"
(root/"runs").mkdir(exist_ok=True)
run=Path(tempfile.mkdtemp(dir=root/"runs",prefix="health-"))
os.chdir(run)
with process("disk-b","smoke",executable=str(root/"bin/checknode")) as p:
    ready=json.loads(p.stdout.readline())
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        port=s.getsockname()[1]
    os.environ.update(IPFS_API="unix://"+str(run/"lab-put.sock"),
                      IPFS_GATEWAY="http://"+ready["gateway"],
                      STATE_DB=str(run/"state.sqlite"), BIND="127.0.0.1", PORT=str(port))
    with subprocess.Popen([root/"deploy/start.sh","--no-enable-bsc","--no-enable-solana",
                           "--no-enable-robinhood"]) as service:
        try:
            for _ in range(60):
                if service.poll() is not None:
                    raise RuntimeError("early exit")
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health",timeout=1) as f:
                        reply=json.load(f)
                    assert reply["ok"] and not reply["sources"]["running"]
                    print("health OK",reply["queue"],"pending", flush=True)
                    break
                except OSError:
                    time.sleep(.2)
            else:
                raise RuntimeError("health timeout")
        finally:
            if service.poll() is None:
                service.terminate()
            service.wait(timeout=6)

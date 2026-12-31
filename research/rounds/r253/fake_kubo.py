"""In-memory Kubo block/put test double for R253 isolated accelerator races.

It implements only the small private API surface used by the engine.  Blocks
are kept in memory and exposed through block/get so the experiment driver can
parse metadata without contacting a real Kubo or public gateway.
"""
import base64
import hashlib
import json
import sys
import threading
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58encode(raw):
    num = int.from_bytes(raw, "big")
    out = ""
    while num:
        num, rem = divmod(num, 58)
        out = ALPHABET[rem] + out
    pad = 0
    for x in raw:
        if x == 0:
            pad += 1
        else:
            break
    return "1" * pad + (out or "")


def varint(value):
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def cid_for(data, query):
    digest = hashlib.sha256(data).digest()
    mh = bytes([0x12, 0x20]) + digest
    if "format=v0" in query:
        return b58encode(mh)
    codec = 0x70 if "cid-codec=dag-pb" in query else 0x55
    raw = varint(1) + varint(codec) + mh
    return "b" + base64.b32encode(raw).decode("ascii").lower().rstrip("=")


def unixfs_file_block(data):
    if len(data) > 262144:
        return None
    payload = b"\x08\x02" + b"\x12" + varint(len(data)) + data + b"\x18" + varint(len(data))
    return b"\x0a" + varint(len(payload)) + payload


def add_cid(block, data, query):
    args = parse_qs(query)
    version = (args.get("cid-version") or ["1"])[0]
    raw_leaves = (args.get("raw-leaves") or ["false"])[0] == "true"
    if version == "0":
        return cid_for(block, "format=v0")
    if raw_leaves and len(block) <= 262144:
        # This fake only receives the original small file here. A CIDv1
        # raw-leaves add of a small file is the raw block itself.
        return cid_for(data, "raw=1")
    return cid_for(block, "cid-codec=dag-pb")


def multipart_file(body, content_type):
    msg = BytesParser().parsebytes(
        b"Content-Type: " + content_type.encode("utf-8") + b"\r\n\r\n" + body
    )
    if not msg.is_multipart():
        return None
    parts = msg.get_payload()
    if not isinstance(parts, list):
        return None
    for part in parts:
        data = part.get_payload(decode=True)
        if data is not None:
            return data
    return None


class Store:
    def __init__(self):
        self.lock = threading.Lock()
        self.blocks = {}
        self.puts = 0
        self.bytes = 0

    def put(self, key, data):
        with self.lock:
            self.blocks[key] = data
            self.puts += 1
            self.bytes += len(data)

    def get(self, key):
        with self.lock:
            return self.blocks.get(key)

    def stats(self):
        with self.lock:
            return {"puts": self.puts, "bytes": self.bytes, "keys": len(self.blocks)}


def make_handler(store):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            return

        def send_bytes(self, status, data, content_type="application/octet-stream"):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def send_json(self, status, row):
            self.send_bytes(status, json.dumps(row, separators=(",", ":")).encode(), "application/json")

        def do_POST(self):
            parsed = urlparse(self.path)
            if parsed.path == "/api/v0/block/put":
                length = int(self.headers.get("Content-Length") or 0)
                if length > 8 << 20:
                    self.send_json(413, {"Message": "too large"})
                    return
                body = self.rfile.read(length)
                data = multipart_file(body, self.headers.get("Content-Type") or "")
                if data is None or len(data) > 4 << 20:
                    self.send_json(400, {"Message": "bad multipart block"})
                    return
                key = cid_for(data, parsed.query)
                store.put(key, data)
                self.send_json(200, {"Key": key, "Size": len(data)})
                return
            if parsed.path == "/api/v0/block/get":
                args = parse_qs(parsed.query).get("arg", [])
                data = store.get(args[0]) if args else None
                if data is None:
                    self.send_json(404, {"Message": "block not found"})
                else:
                    self.send_bytes(200, data)
                return
            if parsed.path == "/api/v0/add":
                length = int(self.headers.get("Content-Length") or 0)
                if length > 9 << 20:
                    self.send_json(413, {"Message": "too large"})
                    return
                body = self.rfile.read(length)
                data = multipart_file(body, self.headers.get("Content-Type") or "")
                block = unixfs_file_block(data or b"")
                if data is None or block is None:
                    self.send_json(400, {"Message": "unsupported fake add"})
                    return
                args = parse_qs(parsed.query)
                raw_leaves = (args.get("raw-leaves") or ["false"])[0] == "true"
                stored = data if raw_leaves and (args.get("cid-version") or ["1"])[0] != "0" else block
                key = add_cid(block, data, parsed.query)
                if (args.get("only-hash") or ["false"])[0] != "true":
                    store.put(key, stored)
                self.send_bytes(200, (json.dumps({"Hash": key, "Size": len(data)}) + "\n").encode(), "application/json")
                return
            if parsed.path == "/api/v0/pin/add":
                args = parse_qs(parsed.query).get("arg", [])
                if args:
                    self.send_json(200, {"Pins": [args[0]]})
                else:
                    self.send_json(400, {"Message": "missing pin"})
                return
            self.send_json(404, {"Message": "not implemented"})

        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/api/v0/block/get":
                args = parse_qs(parsed.query).get("arg", [])
                data = store.get(args[0]) if args else None
                if data is None:
                    self.send_json(404, {"Message": "block not found"})
                else:
                    self.send_bytes(200, data)
                return
            if parsed.path == "/lab/stats":
                self.send_json(200, store.stats())
                return
            if parsed.path == "/api/v0/id":
                self.send_json(200, {"ID": "r253-fake-kubo"})
                return
            self.send_json(404, {"Message": "not implemented"})

    return Handler


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    store = Store()
    srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(store))
    print(json.dumps({"port": srv.server_address[1]}), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()

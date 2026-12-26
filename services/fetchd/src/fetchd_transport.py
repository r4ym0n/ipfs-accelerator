"""Network, HTTP race, Kubo RPC and verified writeback primitives."""
import http.client
import ipaddress
import json
import logging
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

if __package__:
    from .fetchd_core import *  # noqa: F401,F403
else:
    from fetchd_core import *  # noqa: F401,F403

log = logging.getLogger("fetchd")
def public_url_error(url):
    """基础 SSRF 防护：拒绝私网/环回/链路本地地址。不能完全替代出口防火墙。"""
    try:
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            return "bad_url"
        if parsed.username or parsed.password:
            return "userinfo_url"
        host = parsed.hostname.strip("[]")
        try:
            ips = [ipaddress.ip_address(host)]
        except ValueError:
            try:
                infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80),
                                           type=socket.SOCK_STREAM)
            except OSError:
                return "dns_error"
            ips = []
            for info in infos:
                try:
                    ip = ipaddress.ip_address(info[4][0])
                    if ip not in ips:
                        ips.append(ip)
                except ValueError:
                    pass
        if not ips:
            return "dns_error"
        for ip in ips:
            if (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
                    or ip.is_unspecified or ip.is_reserved):
                return "non_public_ip"
        return ""
    except Exception:  # noqa: BLE001
        return "bad_url"

class PublicRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        err = public_url_error(newurl)
        if err:
            raise urllib.error.HTTPError(req.full_url, code, "redirect_" + err, headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)

PUBLIC_REDIRECT_OPENER = urllib.request.build_opener(PublicRedirectHandler())


def http_get(url, timeout=20, max_bytes=MAX_IMAGE_BYTES, untrusted=False, headers=None):
    t0 = time.time()
    try:
        opener = urllib.request.urlopen
        if untrusted:
            err = public_url_error(url)
            if err:
                return FetchResult(0, b"", int((time.time() - t0) * 1000), err)
            opener = PUBLIC_REDIRECT_OPENER.open
        req = urllib.request.Request(url, headers={**UA, **(headers or {})})
        with opener(req, timeout=timeout) as r:
            body = r.read(max_bytes + 1)
            if len(body) > max_bytes:
                return FetchResult(r.status, b"", int((time.time() - t0) * 1000), "too_large",
                                   r.headers.get("content-type", ""))
            return FetchResult(r.status, body, int((time.time() - t0) * 1000), "",
                               r.headers.get("content-type", ""))
    except urllib.error.HTTPError as e:
        return FetchResult(e.code, b"", int((time.time() - t0) * 1000), "http_error")
    except Exception as e:  # noqa: BLE001 - 网络层错误类型很多，统一落到状态库
        return FetchResult(0, b"", int((time.time() - t0) * 1000), type(e).__name__ + ":" + str(e)[:80])

def race_get(candidates, timeout=25):
    """并发请求多个 URL，第一个 200 且非空 body 的胜出。"""
    t0 = time.time()
    lock = threading.Lock()
    done = []

    def run(name, url, untrusted=False):
        r = http_get(url, timeout=timeout, untrusted=untrusted)
        r.winner = name
        with lock:
            done.append(r)

    for item in candidates:
        name, url = item[:2]
        untrusted = item[2] if len(item) > 2 else False
        threading.Thread(target=run, args=(name, url, untrusted), daemon=True).start()
    while time.time() - t0 < timeout:
        with lock:
            snap = list(done)
        for r in snap:
            if r.status == 200 and r.body:
                return r
        if len(snap) >= len(candidates):
            break
        time.sleep(0.005)
    with lock:
        snap = list(done)
    if snap:
        return snap[0]
    return FetchResult(0, b"", int((time.time() - t0) * 1000), "race_timeout", winner="none")

def url_join(base, path):
    return base.rstrip("/") + path

def race_verified(candidates, timeout=25, pin=None, direct=None):
    """并发请求 (name, url, headers, max_bytes, check)。check(result) 在请求线程里校验并写入 kubo，
    返回导入方式（raw/car/readd）即胜出；第一个胜出者返回后其余线程不再导入。
    pin=(thread, box) 时 pin 通道也参赛：bitswap 先拉完就直接返回 via=bitswap。"""
    t0 = time.time()
    box = pin[1] if pin else {}
    if not candidates and not pin and not direct:
        return FetchResult(0, b"", 0, "no_trustless_source", winner="none")
    lock = threading.Lock()
    won = threading.Event()
    done = []

    def run(name, url, headers, max_bytes, check):
        r = http_get(url, timeout=timeout, max_bytes=max_bytes, headers=headers)
        r.winner = name
        if r.status == 200 and r.body and not won.is_set():
            try:
                r.via = check(r) or ""
                if not r.via:
                    r.error = r.error or "verify_failed"
            except Exception as e:  # noqa: BLE001
                r.error = "verify:" + str(e)[:80]
        with lock:
            done.append(r)
        if r.via:
            won.set()

    def run_direct():
        try:
            r = direct()
        except Exception as exc:
            r = FetchResult(0, b"", 0, error=type(exc).__name__, winner="direct")
        with lock:
            done.append(r)
        if r.via:
            won.set()

    if direct:
        threading.Thread(target=run_direct, daemon=True).start()
    for item in candidates:
        threading.Thread(target=run, args=item, daemon=True).start()
    while time.time() - t0 < timeout:
        with lock:
            snap = list(done)
        for r in snap:
            if r.via:
                return r
        if box.get("ok"):
            won.set()
            return FetchResult(200, b"", int((time.time() - t0) * 1000), winner="pin", via="bitswap")
        if len(snap) >= len(candidates) + int(direct is not None):
            break
        won.wait(0.01)
    with lock:
        snap = list(done)
    for r in snap:
        if r.via:
            return r
    summary = ",".join(f"{r.winner}:{r.status or r.error[:24]}" for r in snap) or "race_timeout"
    statuses = [r.status for r in snap if r.status]
    return FetchResult(max(statuses) if statuses else 0, b"", int((time.time() - t0) * 1000), summary[:160], winner="none")

def unix_post(path, target, data, headers, timeout, limit, method="POST"):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        sock.connect(path)
        conn = http.client.HTTPConnection("localhost", timeout=timeout)
        conn.sock = sock
        try:
            conn.request(method, target, body=data, headers=headers or {})
            with conn.getresponse() as res:
                body = res.read(limit+1)
                if res.status != 200 or len(body) > limit:
                    raise OSError(f"local RPC {res.status}")
                return body
        finally:
            conn.close()


def trustless_candidates(api, cid, parsed, upstream_gateway, fallback_gateways, max_bytes):
    """按 CID 类型生成可校验的上游请求：
    raw → 任意 gateway 原文件按 hash 校验后 block/put；
    dag-pb → 上游专用 gateway 取原文件按 CID 参数重算后 add；fallback gateway 取 CAR，逐块校验且确认 DAG 完整后 dag/import。"""
    gateways = []
    if upstream_gateway:
        gateways.append(("upstream", upstream_gateway))
    for i, g in enumerate(fallback_gateways):
        gateways.append((f"fallback-{i}", g))
    seen = set()
    gateways = [(n, g.rstrip("/")) for n, g in gateways
                if g.rstrip("/") not in seen and not seen.add(g.rstrip("/"))]
    path = "/ipfs/" + cid
    codec = parsed[0] if parsed else None
    out = []

    def check_raw(r):
        if not verify_block(parsed, r.body):
            return ""
        ipfs_block_put(api, r.body, "raw")
        return "raw"

    def check_car(r):
        err = verify_car(r.body, parsed)
        if err:
            r.error = err
            return ""
        ipfs_dag_import(api, r.body)
        return "car"

    def check_readd(r):
        combos = [(0, False)] if cid.startswith("Qm") else [(1, True), (1, False)]
        for version, raw_leaves in combos:
            h = ipfs_add(api, r.body, pin=False, only_hash=True, cid_version=version, raw_leaves=raw_leaves)
            if same_cid(h, cid):
                ipfs_add(api, r.body, pin=False, cid_version=version, raw_leaves=raw_leaves)
                return "readd"
        r.error = "readd_mismatch"
        return ""

    car_max = max_bytes + 256 * 1024
    for name, g in gateways:
        if codec == CODEC_RAW:
            out.append((name, g + path, None, max_bytes, check_raw))
        elif codec == CODEC_DAG_PB and name == "upstream":
            out.append((name, g + path, None, max_bytes, check_readd))
        else:
            out.append((name + "-car", g + path + "?format=car&dag-scope=all", CAR_ACCEPT, car_max, check_car))
    return out


def upstream_key(upstream_gateway):
    normalized = (upstream_gateway or "").rstrip("/")
    if normalized == PUMP_GATEWAY:
        return "pump"
    if normalized == FLAP_GATEWAY:
        return "flap"
    return ""


def direct_warm(path, api, cid, limit, timeout, source=None, upstream=None, kind=None):
    start = time.monotonic()
    request = json.dumps({"cid": cid, "limit": limit, "api": api, "metadata": limit == MAX_META_BYTES}).encode()
    target = "/v1/warm"
    if source in ("ipni","platform","solana","bsc","retry"):
        priority = "background" if source == "retry" else ("confirmed" if source in ("solana","bsc") else "speculative")
        target = "/v1/tasks"
        payload = {"cid": cid, "source": source, "kind": kind or ("metadata" if limit == MAX_META_BYTES else "image"), "priority": priority}
        key = upstream_key(upstream)
        if key:
            payload["upstream"] = key
        request = json.dumps(payload).encode()
    ack = json.loads(unix_post(path, target, request, {"Content-Type": "application/json"},
                               min(6.5, timeout), 4096))
    if ack.get("cid") != cid or not 1 <= ack.get("blocks", 0) <= 65:
        raise ValueError("invalid direct receipt")
    return FetchResult(200, b"", int((time.monotonic()-start)*1000),
                       winner="direct:" + ack["root_peer"], via="direct",
                       pin_pending=ack.get("pin_pending"))

def direct_pin(path, cid, timeout=0):
    timeout_ms = max(0, int(timeout * 1000))
    request = json.dumps({"cid": cid, "timeout_ms": timeout_ms}).encode()
    rpc_timeout = min(62, max(2, timeout + 1)) if timeout else 2
    raw = unix_post(path, "/v1/pin", request, {"Content-Type": "application/json"}, rpc_timeout, 4096)
    return json.loads(raw)

def ipfs_api(api_base, path, data=None, headers=None, timeout=30):
    if api_base.startswith("unix://"):
        return unix_post(api_base[7:], "/api/v0/"+path, data, headers, timeout, 2**20)
    url = api_base.rstrip("/") + "/api/v0/" + path
    req = urllib.request.Request(url, data=data, headers=headers or {}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()

def multipart_file(body, filename="file"):
    boundary = "----meme-image-fetchd-" + hashlib.sha256(body).hexdigest()[:16]
    head = (
        "--" + boundary + "\r\n"
        'Content-Disposition: form-data; name="file"; filename="' + filename + '"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode()
    tail = ("\r\n--" + boundary + "--\r\n").encode()
    return head + body + tail, {"Content-Type": "multipart/form-data; boundary=" + boundary}

def ipfs_add(api_base, body, filename="image", pin=True, only_hash=False, cid_version=None, raw_leaves=None):
    params = {"pin": str(pin).lower(), "quieter": "true"}
    if only_hash:
        params["only-hash"] = "true"
    if cid_version is not None:
        params["cid-version"] = str(cid_version)
    if raw_leaves is not None:
        params["raw-leaves"] = str(raw_leaves).lower()
    data, headers = multipart_file(body, filename)
    raw = ipfs_api(api_base, "add?" + urllib.parse.urlencode(params), data=data, headers=headers, timeout=60)
    last = raw.decode("utf-8", "replace").strip().splitlines()[-1]
    return json.loads(last)["Hash"]

def ipfs_cat(api_base, cid, max_bytes=MAX_META_BYTES, timeout=10):
    """Read a small object from the local Kubo API after it has been verified/writebacked."""
    path = "cat?" + urllib.parse.urlencode({"arg": cid})
    if api_base.startswith("unix://"):
        raw = unix_post(api_base[7:], "/api/v0/" + path, b"", {}, timeout, max_bytes)
    else:
        url = api_base.rstrip("/") + "/api/v0/" + path
        req = urllib.request.Request(url, data=b"", method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError("cat_too_large")
    return raw


def ipfs_block_put(api_base, body, codec="raw"):
    data, headers = multipart_file(body, "block")
    raw = ipfs_api(api_base, "block/put?" + urllib.parse.urlencode({"cid-codec": codec, "mhtype": "sha2-256"}),
                   data=data, headers=headers, timeout=30)
    return json.loads(raw.decode("utf-8", "replace"))["Key"]

def ipfs_dag_import(api_base, car):
    data, headers = multipart_file(car, "import.car")
    ipfs_api(api_base, "dag/import?pin-roots=false&silent=true", data=data, headers=headers, timeout=60)

def ipfs_pin(api_base, cid):
    ipfs_api(api_base, "pin/add?" + urllib.parse.urlencode({"arg": cid}), data=b"", timeout=60)

def ipfs_block_size(api_base, cid):
    try:
        raw = ipfs_api(api_base, "block/stat?" + urllib.parse.urlencode({"arg": cid, "offline": "true"}),
                       data=b"", timeout=5)
        return json.loads(raw.decode("utf-8", "replace")).get("Size")
    except Exception:  # noqa: BLE001
        return None

def ipfs_present(api_base, cid):
    if ipfs_block_size(api_base, cid) is None:
        return False
    parsed = decode_cid(cid)
    if parsed and parsed[0] == CODEC_RAW:
        return True
    # A progressively written root may still have missing descendants.
    try:
        query = urllib.parse.urlencode({"arg": cid, "type": "recursive", "offline": "true"})
        result = json.loads(ipfs_api(api_base, "pin/ls?" + query, data=b"", timeout=2))
        return any(same_cid(k, cid) for k in result.get("Keys", {}))
    except Exception:
        return False

PIN_LOCK = threading.Lock()
PINS = {}
PIN_BACKGROUND_RETRY_DELAYS = (0.5, 1.0)


def start_pin(api_base, cid, force=False):
    """后台 pin/add；同一 CID 在途或已成功时复用，重试不会重复发起。返回 (thread, box)。
    force 只在内容已确认写入后使用：原 pin 可能仍在等 bitswap，新 pin 能直接看到本地块。"""
    with PIN_LOCK:
        cur = PINS.get((api_base, cid))
        if cur and not force and (cur[0].is_alive() or cur[1].get("ok")):
            return cur
        box = {"t0": time.time()}

        def run():
            try:
                ipfs_pin(api_base, cid)
                box["ok"] = True
            except Exception as e:  # noqa: BLE001
                box["ok"] = False
                box["error"] = str(e)[:120]
            box["t1"] = time.time()

        t = threading.Thread(target=run, daemon=True, name="pin-" + cid[:12])
        PINS[(api_base, cid)] = (t, box)
        if len(PINS) > 5000:
            cutoff = time.time() - 600
            for k in [k for k, (th, b) in PINS.items() if not th.is_alive() and b.get("t1", 0) < cutoff]:
                PINS.pop(k, None)
        t.start()
    return t, box

def wait_ipfs(api_base, timeout=90):
    deadline = time.time() + timeout
    waiting = False
    while True:
        try:
            ipfs_api(api_base, "id", data=b"", timeout=5)
            if waiting:
                log.info("ipfs api ready")
            return
        except Exception as e:
            if not waiting:
                log.info("waiting for ipfs api: %s", str(e)[:120])
                waiting = True
            if time.time() >= deadline:
                raise RuntimeError(f"ipfs api not ready after {timeout}s: {e}") from e
            time.sleep(1)

def bsc_rpc(rpc_url, method, params, timeout=15):
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(rpc_url, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        out = json.loads(r.read())
    if "error" in out:
        raise RuntimeError(str(out["error"])[:160])
    return out["result"]

def json_get(url, timeout=20):
    r = http_get(url, timeout=timeout, max_bytes=4 * 1024 * 1024)
    if r.status != 200:
        raise RuntimeError(f"GET {url} -> {r.status} {r.error}")
    return json.loads(r.body.decode("utf-8", "replace"))

def post_json(url, payload, timeout=20, headers=None):
    data = json.dumps(payload).encode()
    h = {"Accept": "application/json", "Content-Type": "application/json", **UA}
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, data=data, headers=h, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))

def resolve_image_path(socket, api, normalized):
    cid, path = split_ipfs_ref(normalized)
    request = json.dumps(dict(api=api, ref=normalized), ensure_ascii=False).encode()
    result = json.loads(unix_post(socket, "/v1/resolve-path", request,
                                  {"Content-Type": "application/json"}, 5, 4096))
    dirs, child = result["Directories"], result["Child"]
    if (not isinstance(dirs, list) or not dirs or dirs[0] != cid or len(dirs) != path.count("/")
            or not all(isinstance(x, str) and supported_root(x) for x in [*dirs, child])):
        raise ValueError("invalid path receipt")
    return dirs, child

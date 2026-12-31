"""Shared types, CID codecs and chain event primitives for fetchd."""
import base64
import hashlib
import logging
import os
import re
import threading
import time
import urllib.parse
from collections import deque
from dataclasses import dataclass, fields

log = logging.getLogger("fetchd")
UA = {"User-Agent": "meme-image-fetchd/0.1"}
MAX_IMAGE_BYTES = 8 * 1024 * 1024
CID_RE = re.compile(r"^(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{20,}|bafk[a-z2-7]{20,})")

DEFAULT_BSC_RPC = "https://bsc-rpc.publicnode.com"
FLAP_PORTAL = "0xe2cE6ab80874Fa9Fa2aAE65D277Dd6B8e65C9De0"
FLAP_TOPIC0 = "0x504e7f360b2e5fe33cbaaae4c593bc55305328341bf79009e43e0e3b7f699603"
FLAP_GATEWAY = "https://flap.mypinata.cloud"
PUMP_GATEWAY = "https://pump.mypinata.cloud"
PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
# Fixed pump.fun mint-authority PDA. create/create_v2 transactions include it,
# while buys/sells do not; use it to narrow create intake filters.
PUMP_MINT_AUTHORITY = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
PUMP_CREATE_DISCRIMINATOR = hashlib.sha256(b"event:CreateEvent").digest()[:8]
CHORD = "https://api.getchord.xyz"
SHRINE_BNB_WS = "wss://api.shrine.trade/bnb/api/launches/ws?protocols=FLAP"
DEFAULT_FALLBACK_GATEWAYS = "https://ipfs.filebase.io,https://gateway.pinata.cloud"
MAX_META_BYTES = 1024 * 1024
CAR_ACCEPT = {"Accept": "application/vnd.ipld.car"}
B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
CODEC_RAW = 0x55
CODEC_DAG_PB = 0x70
MH_IDENTITY = 0x00
MH_SHA2_256 = 0x12

KIND_TOKEN_EVENT = "token_event"
KIND_METADATA = "metadata"
KIND_IMAGE = "image"
KIND_UNKNOWN = "unknown"
TRUST_CONFIRMED = "confirmed"
TRUST_SPECULATIVE = "speculative"
TRUST_HINT = "hint"
SIGNAL_KINDS = frozenset((KIND_TOKEN_EVENT, KIND_METADATA, KIND_IMAGE, KIND_UNKNOWN))
SIGNAL_TRUSTS = frozenset((TRUST_CONFIRMED, TRUST_SPECULATIVE, TRUST_HINT))

@dataclass(frozen=True)
class SourceSpec:
    """Declared first-layer source shape: transport plus the Signal kind/trust pairs it may emit."""
    chain: str
    transport: str
    signals: tuple[tuple[str, str], ...]

    @property
    def binds_tokens(self):
        return (KIND_TOKEN_EVENT, TRUST_CONFIRMED) in self.signals

@dataclass(frozen=True)
class Signal:
    """First-layer input contract: source evidence before admission or retry state."""
    source: str
    chain: str = ""
    key: str = ""
    token: str = ""
    symbol: str = ""
    image_ref: str = ""
    metadata_ref: str = ""
    upstream_gateway: str = ""
    event_ts: int = 0
    event_key: str = ""
    seen_ms: int = 0
    received_ns: int = 0
    kind: str = KIND_TOKEN_EVENT
    trust: str = TRUST_CONFIRMED
    cid: str = ""

@dataclass(frozen=True)
class Candidate:
    """Internal admitted queue item: Signal evidence plus retry/queue state."""
    source: str
    chain: str
    key: str
    token: str
    symbol: str
    image_ref: str = ""
    metadata_ref: str = ""
    upstream_gateway: str = ""
    event_ts: int = 0
    event_key: str = ""
    seen_ms: int = 0
    attempt: int = 0
    received_ns: int = 0
    queued_ns: int = 0
    kind: str = KIND_TOKEN_EVENT
    trust: str = TRUST_CONFIRMED
    cid: str = ""

def validate_signal(signal):
    if signal.kind not in SIGNAL_KINDS:
        raise ValueError("invalid signal kind")
    if signal.trust not in SIGNAL_TRUSTS:
        raise ValueError("invalid signal trust")
    return signal

def candidate_from_signal(signal):
    validate_signal(signal)
    if isinstance(signal, Candidate):
        return signal
    values = {field.name: getattr(signal, field.name) for field in fields(Signal)}
    return Candidate(**values)

@dataclass(frozen=True)
class Admission:
    accepted: bool
    reason: str
    first_source: str = ""
    first_ms: int = 0
    lag_ms: int = 0
    image_hint_offered: bool = False
    metadata_hint_offered: bool = False

class AdmissionFull(Exception):
    pass

@dataclass
class FetchResult:
    status: int
    body: bytes
    ms: int
    error: str = ""
    content_type: str = ""
    winner: str = ""
    via: str = ""
    pin_pending: bool | None = None

@dataclass
class Warm:
    """单个 CID 预热结果。fetch_ms：拿到可校验字节；pin 在后台收尾。"""
    ok: bool
    via: str = ""
    winner: str = ""
    error: str = ""
    body: bytes = b""
    content_type: str = ""
    fetch_ms: int = 0
    pin_ms: int = 0
    total_ms: int = 0
    pin_pending: bool = False

def now_ms():
    return int(time.time() * 1000)

def split_ipfs_ref(ref):
    """拆出 (cid, path)。支持 ipfs://CID/path、gateway URL、裸 CID；非 IPFS 返回空。"""
    s = (ref or "").strip()
    if not s:
        return "", ""
    if s.startswith("ipfs://"):
        s = s[7:]
    elif "/ipfs/" in s:
        s = s.split("/ipfs/", 1)[1]
    elif s.startswith(("http://", "https://")):
        return "", ""
    head, sep, tail = s.partition("/")
    cid = head.split("?")[0].strip()
    if not CID_RE.match(cid):
        return "", ""
    path = ("/" + tail.split("?", 1)[0]) if sep else ""
    return cid, path

def cid_from_ref(ref):
    return split_ipfs_ref(ref)[0]

def describe_ref(ref):
    cid = cid_from_ref(ref)
    if cid:
        return "cid:" + cid[:12]
    try:
        host = urllib.parse.urlparse(ref).netloc
        if host:
            return "url:" + host
    except ValueError as e:
        log.debug("describe_ref failed error=%s", str(e)[:80])
    return "empty"

def looks_like_image(body, content_type=""):
    """低成本图片校验：magic bytes 或 image/* content-type。SVG 只允许在小尺寸内出现。"""
    if not body or len(body) > MAX_IMAGE_BYTES:
        return False
    ct = (content_type or "").split(";", 1)[0].strip().lower()
    if ct.startswith("image/"):
        return True
    if body.startswith((b"\xff\xd8\xff", b"\x89PNG\r\n\x1a\n", b"GIF87a", b"GIF89a")):
        return True
    if len(body) > 12 and body[4:12] in (b"ftypavif", b"ftypheic", b"ftypmif1"):
        return True
    if body.startswith(b"RIFF") and body[8:12] == b"WEBP":
        return True
    head = body[:256].lstrip().lower()
    return head.startswith(b"<svg") or head.startswith(b"<?xml") and b"<svg" in head[:200]

def b58decode(s):
    n = 0
    for ch in s:
        n = n * 58 + B58_ALPHABET.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return b"\x00" * (len(s) - len(s.lstrip("1"))) + raw

def b58encode(raw):
    n = int.from_bytes(raw, "big")
    out = ""
    while n:
        n, idx = divmod(n, 58)
        out = B58_ALPHABET[idx] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (out or "1")

def decode_pump_create_event(raw):
    """Decode the pump.fun Anchor CreateEvent payload emitted in Program data."""
    if raw[:8] != PUMP_CREATE_DISCRIMINATOR:
        return None
    pos = 8
    field = b""
    for _ in range(3):
        if pos + 4 > len(raw):
            return None
        size = int.from_bytes(raw[pos:pos + 4], "little")
        pos += 4
        if size > 4096 or pos + size > len(raw):
            return None
        field = raw[pos:pos + size]
        pos += size
    if pos + 32 > len(raw):
        return None
    mint = b58encode(raw[pos:pos + 32])
    try:
        uri = field.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return mint, uri

def pump_create_events_from_logs(logs):
    """Extract pump.fun create events only when Program data is inside the pump invocation."""
    stack = []
    found = []
    for line in logs or []:
        if line.startswith("Program ") and " invoke [" in line:
            stack.append(line.split()[1])
        elif stack and (line == "Program " + stack[-1] + " success"
                        or line.startswith("Program " + stack[-1] + " failed:")):
            stack.pop()
        elif stack and stack[-1] == PUMP_PROGRAM and line.startswith("Program data: "):
            try:
                decoded = decode_pump_create_event(base64.b64decode(line[14:], validate=True))
            except ValueError:
                continue
            if decoded and decoded not in found:
                found.append(decoded)
    return found

def split_ws_urls(raw):
    out = []
    for url in (raw or "").split(","):
        url = url.strip()
        if url and url not in out:
            out.append(url)
    return out

def endpoint_authority(url):
    """Return scheme://host[:port], never credentials, path, query or fragment."""
    try:
        parsed = urllib.parse.urlsplit(url or "")
        host = parsed.hostname
        if not parsed.scheme or not host:
            return ""
        if ":" in host and not host.startswith("["):
            host = "[" + host + "]"
        try:
            port = parsed.port
        except ValueError:
            port = None
        return parsed.scheme + "://" + host + ((":" + str(port)) if port else "")
    except ValueError:
        return ""

def read_varint(buf, i):
    n = shift = 0
    while True:
        if i >= len(buf):
            raise ValueError("varint_eof")
        b = buf[i]
        i += 1
        n |= (b & 0x7F) << shift
        if not b & 0x80:
            return n, i
        shift += 7
        if shift > 63:
            raise ValueError("varint_overflow")

def pb_fields(buf):
    """遍历 protobuf 字段，产出 (field, wire_type, value)。只支持 DAG-PB 使用的常见 wire type。"""
    i = 0
    while i < len(buf):
        key, i = read_varint(buf, i)
        field, wire = key >> 3, key & 7
        if field <= 0:
            raise ValueError("pb_field")
        if wire == 0:
            value, i = read_varint(buf, i)
        elif wire == 1:
            if i + 8 > len(buf):
                raise ValueError("pb_eof")
            value = bytes(buf[i:i + 8])
            i += 8
        elif wire == 2:
            n, i = read_varint(buf, i)
            if i + n > len(buf):
                raise ValueError("pb_eof")
            value = bytes(buf[i:i + n])
            i += n
        elif wire == 5:
            if i + 4 > len(buf):
                raise ValueError("pb_eof")
            value = bytes(buf[i:i + 4])
            i += 4
        else:
            raise ValueError("pb_wire")
        yield field, wire, value

def dag_pb_links(data):
    """DAG-PB PBNode → linked CIDs。只解析 PBLink.hash，忽略 name/tsize。"""
    links = []
    for field, wire, value in pb_fields(data):
        if field != 2 or wire != 2:
            continue
        cid_bin = None
        for link_field, link_wire, link_value in pb_fields(value):
            if link_field == 1 and link_wire == 2:
                cid_bin = link_value
                break
        if cid_bin is None:
            raise ValueError("pb_link_hash")
        parsed, end = parse_cid_bytes(cid_bin)
        if end != len(cid_bin):
            raise ValueError("pb_link_cid")
        links.append(parsed)
    return links

def parse_cid_bytes(buf, i=0):
    """二进制 CID → ((codec, mh_code, digest), next_i)。CIDv0 视为 dag-pb + sha2-256。"""
    if buf[i:i + 2] == b"\x12\x20":
        if len(buf) < i + 34:
            raise ValueError("cid_eof")
        return (CODEC_DAG_PB, MH_SHA2_256, bytes(buf[i + 2:i + 34])), i + 34
    version, i = read_varint(buf, i)
    if version != 1:
        raise ValueError("cid_version")
    codec, i = read_varint(buf, i)
    code, i = read_varint(buf, i)
    size, i = read_varint(buf, i)
    digest = bytes(buf[i:i + size])
    if len(digest) != size:
        raise ValueError("cid_eof")
    return (codec, code, digest), i + size

def decode_cid(cid):
    """文本 CID（Qm… / base32 b…）→ (codec, mh_code, digest)；无法解析返回 None。"""
    try:
        if cid.startswith("Qm"):
            raw = b58decode(cid)
            return parse_cid_bytes(raw)[0] if len(raw) == 34 else None
        if cid.startswith("b"):
            body = cid[1:].upper()
            raw = base64.b32decode(body + "=" * (-len(body) % 8))
            parsed, end = parse_cid_bytes(raw)
            return parsed if end == len(raw) else None
    except ValueError:
        return None
    return None

def same_cid(a, b):
    da = decode_cid(a)
    return da is not None and da == decode_cid(b)

def cid_identity_key(cid):
    """内容身份键：codec+multihash。CIDv0/CIDv1 同 codec 别名合并，codec 不混用。"""
    parsed = decode_cid(cid)
    if not parsed:
        return ""
    codec, code, digest = parsed
    return f"{codec}:{code}:{digest.hex()}"

def verify_block(parsed, data):
    if not parsed:
        return False
    _codec, code, digest = parsed
    if code == MH_SHA2_256:
        return hashlib.sha256(data).digest() == digest
    if code == MH_IDENTITY:
        return data == digest
    return False

def car_blocks(body):
    """CARv1 → [((codec, mh_code, digest), data)]。header 只跳过，root 由调用方按目标 CID 校验。"""
    hlen, i = read_varint(body, 0)
    i += hlen
    if hlen <= 0 or i > len(body):
        raise ValueError("car_header")
    out = []
    while i < len(body):
        n, i = read_varint(body, i)
        end = i + n
        if n <= 0 or end > len(body):
            raise ValueError("car_section")
        parsed, j = parse_cid_bytes(body, i)
        if j > end:
            raise ValueError("car_section")
        out.append((parsed, bytes(body[j:end])))
        i = end
    return out

def verify_car(body, want):
    """逐块校验 hash，且从目标 CID 可达的 DAG 链接都必须有块。返回空字符串表示通过。"""
    try:
        blocks = car_blocks(body)
    except ValueError as e:
        return "car_" + str(e)
    for parsed, data in blocks:
        if not verify_block(parsed, data):
            return "car_bad_block"
    by_cid = dict(blocks)
    if want[1] != MH_IDENTITY and want not in by_cid:
        return "car_missing_root"
    todo = [want]
    seen = set()
    while todo:
        cur = todo.pop()
        if cur in seen:
            continue
        seen.add(cur)
        if cur[1] == MH_IDENTITY:
            continue
        data = by_cid.get(cur)
        if data is None:
            return "car_missing_link"
        if cur[0] != CODEC_DAG_PB:
            continue
        try:
            links = dag_pb_links(data)
        except ValueError as e:
            return "car_bad_dag_" + str(e)
        for link in links:
            if link[1] != MH_IDENTITY and link not in by_cid:
                return "car_missing_link"
            if link not in seen:
                todo.append(link)
    return ""

def word(data, i):
    d = data.removeprefix("0x")
    return d[i * 64:(i + 1) * 64]

def abi_str(data, i):
    off = int(word(data, i) or "0", 16)
    if not off:
        return ""
    d = data.removeprefix("0x")
    n = int(d[off * 2:off * 2 + 64] or "0", 16)
    return bytes.fromhex(d[off * 2 + 64:off * 2 + 64 + n * 2]).decode("utf-8", "replace")

def image_path_ref(ref):
    """Normalize a named path locally. Never dial the host embedded in metadata."""
    if os.getenv("ENABLE_UNIXFS_PATHS") != "1" or not isinstance(ref, str) or len(ref) > 4096:
        return ""
    try:
        u = urllib.parse.urlsplit(ref.strip())
        if u.username is not None or u.password is not None:
            return ""
        if u.scheme == "ipfs":
            key = u.netloc + u.path
        elif u.scheme in ("http", "https") and u.netloc and u.path.startswith("/ipfs/"):
            key = u.path[6:]
        elif not u.scheme and not u.netloc:
            key = u.path.removeprefix("/ipfs/")
        else:
            return ""
        cid, *names = key.split("/")
        if not 1 <= len(names) <= 4 or len(cid) > 100:
            return ""
        parsed = decode_cid(cid)
        if not parsed or parsed[:2] != (112, 18) or len(parsed[2]) != 32:
            return ""
        clean = []
        for name in names:
            name = urllib.parse.unquote(name, errors="strict")
            if (not name or name in (".", "..") or len(name.encode()) > 255
                    or any(c in "/\\%" or ord(c) < 32 or 127 <= ord(c) <= 159 for c in name)):
                return ""
            clean.append(urllib.parse.quote(name, safe="+,;=:@$&"))
        return "ipfs://" + cid + "/" + "/".join(clean)
    except (ValueError, UnicodeError):
        return ""

def image_key(ref):
    cid, path = split_ipfs_ref(ref)
    if cid and path:
        return "path:" + hashlib.sha256((cid + path).encode()).hexdigest()
    if cid:
        return "cid:" + cid
    return "url:" + hashlib.sha256((ref or "").encode()).hexdigest()

def supported_root(cid):
    parsed = decode_cid(cid) if cid and len(cid) <= 100 else None
    return bool(parsed and parsed[0] in (85, 112) and parsed[1] == 18 and len(parsed[2]) == 32)

def image_hint(ref):
    if not isinstance(ref, str) or len(ref) > 4096:
        return ""
    cid, tail = split_ipfs_ref(ref.split("?", 1)[0].split("#", 1)[0])
    if not supported_root(cid):
        return ""
    return image_path_ref(ref) if tail else "ipfs://" + cid

def event_image(event):
    return image_hint(event.get("image") or event.get("imageUri") or event.get("image_uri"))

class Latency:
    """内存滚动窗口分位数，给 /health 用；进程重启即清空。"""

    def __init__(self, size=2000):
        self.size = size
        self.lock = threading.Lock()
        self.data = {}

    def add(self, key, value):
        if value is None or value < 0:
            return
        with self.lock:
            self.data.setdefault(key, deque(maxlen=self.size)).append(int(value))

    def summary(self):
        with self.lock:
            snap = {k: sorted(v) for k, v in self.data.items()}
        out = {}
        for k, v in sorted(snap.items()):
            if v:
                out[k] = {"n": len(v), "p50": v[len(v) // 2], "p90": v[min(len(v) - 1, int(len(v) * 0.9))],
                          "p99": v[min(len(v) - 1, int(len(v) * 0.99))]}
        return out

LATENCY = Latency()

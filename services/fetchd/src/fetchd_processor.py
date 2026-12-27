"""Token binding, metadata/image orchestration and preheat workers."""
import json
import logging
import os
import queue
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import replace

if __package__:
    from .fetchd_core import *  # noqa: F401,F403
    from .fetchd_transport import *  # noqa: F401,F403
else:
    from fetchd_core import *  # noqa: F401,F403
    from fetchd_transport import *  # noqa: F401,F403

log = logging.getLogger("fetchd")


class Processor:
    def __init__(self, args, store):
        self.args = args
        self.store = store
        self.t = {}

    def start_pin(self, cid, force=False):
        """后台立即触发 kubo pin/add：本地节点马上开始 bitswap 拉取（缓存抢先），
        与 HTTP race 并行。同一 CID 的在途 pin 跨 worker、跨重试复用。"""
        if not self.args.ipfs_api or not cid:
            return None
        return start_pin(self.args.ipfs_api, cid, force=force)

    def engine_pin(self, cid):
        """通过 Go engine 表达 pin intent；engine 负责去重、后台监督和补 pin。"""
        accelerator = getattr(self.args, "accelerator_socket", "")
        if not accelerator or not cid:
            return None
        try:
            ack = direct_pin(accelerator, cid, timeout=0)
            if ack.get("cid") != cid:
                raise ValueError("bad pin receipt")
        except Exception:
            self.store.incr("pin_engine_miss")
            return None
        self.store.incr("pin_engine_hint")
        return ack

    def wait_engine_pin(self, cid, timeout):
        ack = direct_pin(self.args.accelerator_socket, cid, timeout=timeout)
        if ack.get("cid") != cid:
            return False, "pin:bad_receipt"
        state = ack.get("state")
        if state == "ok":
            return True, ""
        if state == "pending":
            return False, "pin_timeout"
        return False, "pin:" + str(ack.get("error") or "unknown")[:100]

    def wait_managed_pin(self, use_engine, pin, cid, timeout):
        if use_engine:
            try:
                return self.wait_engine_pin(cid, timeout)
            except Exception:
                self.store.incr("pin_engine_miss")
                if pin is None:
                    pin = self.start_pin(cid)
        return self.wait_pin(pin, cid, timeout)

    def wait_pin(self, pin, cid, timeout):
        """等 pin 通道完成。返回 (ok, error)。
        超时但 blocks 已在本地时补一次短 pin：pin/add 对已本地化内容会立即完成。"""
        if pin is None:
            return False, "pin_disabled"
        t, box = pin
        t.join(timeout)
        if box.get("ok"):
            return True, ""
        if t.is_alive() and ipfs_present(self.args.ipfs_api, cid):
            try:
                ipfs_pin(self.args.ipfs_api, cid)
                return True, ""
            except Exception as e:  # noqa: BLE001
                return False, "pin:" + str(e)[:100]
        if t.is_alive():
            return False, "pin_timeout"
        return False, "pin:" + str(box.get("error", "unknown"))[:100]

    def background_pin(self, pin, cid):
        """内容已验证写入后，不把 worker 阻塞在 pin 收尾上。
        后台先给原 pin 一个短窗口；仍未完成就补一个能看到本地块的新 pin。"""
        if pin is None:
            return False
        t, box = pin
        if box.get("ok"):
            return False
        self.store.incr("pin_background")

        def supervise():
            t.join(0.1)
            if box.get("ok"):
                return
            self.store.incr("pin_background_refresh")
            for attempt, delay in enumerate((0,) + PIN_BACKGROUND_RETRY_DELAYS):
                if delay:
                    time.sleep(delay)
                refreshed = self.start_pin(cid, force=attempt == 0)
                if not refreshed:
                    continue
                rt, rbox = refreshed
                rt.join(2)
                if rbox.get("ok"):
                    return
            self.store.incr("pin_background_failed")

        threading.Thread(target=supervise, daemon=True, name="pin-watch-" + cid[:12]).start()
        return True

    def local_image(self, cid, ref=""):
        """从本地 gateway 读回已 pin 内容做图片校验。"""
        _, path = split_ipfs_ref(ref)
        url = self.args.ipfs_gateway.rstrip("/") + "/ipfs/" + cid + path
        return http_get(url, timeout=15)

    def fetch_ipfs(self, cid, original_ref="", upstream_gateway=""):
        """带 path 的 IPFS 引用走这里：字节无法按根 CID 校验，只用于快速取到内容。"""
        _, path = split_ipfs_ref(original_ref)
        ipfs_path = "/ipfs/" + cid + path
        urls = [("node", self.args.ipfs_gateway.rstrip("/") + ipfs_path)]
        if original_ref.startswith(("http://", "https://")):
            urls.append(("origin", original_ref, True))
        if upstream_gateway:
            urls.append(("upstream", upstream_gateway.rstrip("/") + ipfs_path))
        for i, gateway in enumerate(self.args.ipfs_fallback_gateways):
            urls.append((f"fallback-{i}", gateway.rstrip("/") + ipfs_path))
        uniq = []
        seen = set()
        for item in urls:
            _name, url = item[:2]
            if url not in seen:
                seen.add(url)
                uniq.append(item)
        return race_get(uniq, timeout=self.args.race_timeout)

    def trustless_candidates(self, cid, parsed, upstream_gateway, max_bytes):
        return trustless_candidates(self.args.ipfs_api, cid, parsed, upstream_gateway,
                                self.args.ipfs_fallback_gateways, max_bytes)

    def warm_cid(self, cid, upstream_gateway="", timeout=25, max_bytes=MAX_IMAGE_BYTES):
        """把一个无 path 的 CID 预热进本地 kubo。新 engine 统一执行传输竞速、写回和 pin 收尾。"""
        t0 = time.time()
        accelerator = getattr(self.args, "accelerator_socket", "")
        if ipfs_present(self.args.ipfs_api, cid):
            ack = self.engine_pin(cid)
            pending = bool(ack.get("pin_pending")) if ack is not None else self.background_pin(self.start_pin(cid), cid)
            ms = int((time.time() - t0) * 1000)
            return Warm(True, via="local", pin_ms=0, total_ms=ms, pin_pending=pending)
        parsed = decode_cid(cid)
        source = self.t.get("task_source")
        pin = None
        r = None
        if accelerator:
            try:
                r = direct_warm(accelerator, self.args.ipfs_api, cid, max_bytes, timeout,
                                upstream=upstream_gateway, **({"source": source} if source else {}))
                self.store.incr("direct_written")
            except Exception as exc:
                self.store.incr("direct_miss")
                if "local RPC 502" in str(exc):
                    r = FetchResult(0, b"", int((time.time() - t0) * 1000), "direct_miss", winner="direct")
        if r is None:
            # Compatibility for a missing/older engine. New engines own this same
            # trustless race internally; a direct-miss response is not duplicated here.
            pin = self.start_pin(cid)
            r = race_verified(self.trustless_candidates(cid, parsed, upstream_gateway, max_bytes),
                              timeout=timeout, pin=pin)
        fetch_ms = int((time.time() - t0) * 1000)
        if r.via:
            self.store.incr("ipfs_import_" + r.via)
            if r.via == "direct" and r.pin_pending is not None:
                pending = bool(r.pin_pending)
            else:
                if pin is None:
                    pin = self.start_pin(cid)
                pending = self.background_pin(pin, cid)
            total = int((time.time() - t0) * 1000)
            body = r.body if r.via in ("raw", "readd") else b""
            return Warm(True, via=r.via, winner=r.winner, body=body, content_type=r.content_type,
                        fetch_ms=fetch_ms, pin_ms=0, total_ms=total, pin_pending=pending)
        # Legacy compatibility path still gives its pin channel a short rescue window.
        # With a new engine the pin manager continues in the background after direct_miss.
        ok, err = (False, "")
        if pin is not None:
            ok, err = self.wait_pin(pin, cid, self.args.pin_rescue_wait)
        total = int((time.time() - t0) * 1000)
        if ok:
            self.store.incr("ipfs_import_bitswap")
            return Warm(True, via="bitswap", fetch_ms=total, total_ms=total)
        return Warm(False, error=(r.error or err)[:180], fetch_ms=fetch_ms, total_ms=total)

    def fetch_metadata(self, cand):
        ref = cand.metadata_ref
        cid, path = split_ipfs_ref(ref)
        t0 = time.time()
        cache_key = cid_identity_key(cid) if cid and not path else ""
        if cache_key:
            cached = self.store.metadata_image(cache_key)
            if cached:
                self.t["meta_cid"] = cid
                self.t.update(meta_ms=int((time.time() - t0) * 1000), meta_via="parse_cache", meta_winner="cache")
                self.t["meta_status"] = "ok"
                self.store.incr("metadata_parse_cache_hit")
                return cached
        if cid and not path:
            self.t["meta_cid"] = cid
            w = self.warm_cid(cid, cand.upstream_gateway, timeout=self.args.meta_timeout, max_bytes=MAX_META_BYTES)
            self.t.update(meta_ms=w.total_ms, meta_via=w.via, meta_winner=w.winner, meta_pin_pending=w.pin_pending)
            self.t["meta_status"] = "ok" if w.ok else "failed"
            self.store.incr("meta_pin_ok" if w.ok else "meta_pin_failed")
            if not w.ok:
                self.t["retryable"] = True
                raise RuntimeError("metadata " + w.error)
            body = w.body
            if not body:
                lr = http_get(self.args.ipfs_gateway.rstrip("/") + "/ipfs/" + cid, timeout=10,
                              max_bytes=MAX_META_BYTES)
                if lr.status != 200 or not lr.body:
                    raise RuntimeError(f"metadata local_read {lr.status} {lr.error}")
                body = lr.body
        else:
            if cid:
                self.t["meta_cid"] = cid
                if not self.engine_pin(cid):
                    self.start_pin(cid)
                r = self.fetch_ipfs(cid, ref, cand.upstream_gateway)
            else:
                r = http_get(ref, timeout=self.args.fetch_timeout, max_bytes=MAX_META_BYTES, untrusted=True)
            self.t.update(meta_ms=int((time.time() - t0) * 1000), meta_via="http", meta_winner=r.winner)
            if r.status != 200 or not r.body:
                self.t["retryable"] = bool(cid)
                raise RuntimeError(f"metadata {r.status} {r.error}")
            body = r.body
        meta = json.loads(body.decode("utf-8", "replace"))
        image = (meta.get("image") or "").strip() if isinstance(meta, dict) else ""
        if not image:
            raise RuntimeError("metadata has no image")
        if cache_key and self.store.metadata_cached(cache_key, cid, image):
            self.store.incr("metadata_parse_cache_store")
        return image

    def finish(self, cand, key, status, cid="", nbytes=0, error="", source_url=""):
        ready = now_ms() - cand.seen_ms if cand.seen_ms and status == "ok" else None
        self.t["ready_ms"] = ready
        self.store.image_done(key, status, cid=cid, nbytes=nbytes, error=error, source_url=source_url)
        self.store.token_done(cand, key, status, cid=cid, source_url=source_url,
                              meta_cid=self.t.get("meta_cid", ""), meta_status=self.t.get("meta_status", ""),
                              ready_ms=ready)

    def fetch_image_url(self, ref):
        return http_get(ref, timeout=self.args.fetch_timeout, untrusted=True)

    def process(self, cand):
        self.t = {}
        if cand.chain in ("bsc", "solana"):
            self.t["task_source"] = "retry" if cand.attempt else cand.chain
        self.store.incr("candidates_seen")
        ref = cand.image_ref
        if cand.metadata_ref:
            if ref and getattr(self.store, "speculative_hints", None):
                self.store.offer_image(cand)
            try:
                ref = self.fetch_metadata(cand)
            except Exception as e:  # noqa: BLE001
                self.store.incr("metadata_failed")
                self.finish(cand, "meta:" + cand.key, "failed", error=str(e)[:180],
                            source_url=cand.metadata_ref)
                return False
        if not ref:
            self.finish(cand, "img:" + cand.key, "failed", error="empty_image_ref")
            return False

        key = image_key(ref)
        prior = self.store.image_row(key)
        cid, path = split_ipfs_ref(ref)
        self.t["image_cid"] = cid
        if not path and prior and prior[0] == "ok":
            existing_cid = cid or prior[1]
            if existing_cid and ipfs_present(self.args.ipfs_api, existing_cid):
                self.store.incr("images_dedup_hit")
                self.t["image_via"] = "dedup"
                ack = self.engine_pin(existing_cid)
                self.t["pin_pending"] = (bool(ack.get("pin_pending")) if ack is not None
                                         else self.background_pin(self.start_pin(existing_cid), existing_cid))
                self.finish(cand, key, "ok", cid=existing_cid, nbytes=prior[2] or 0, source_url=ref)
                return True

        if cid and not path:
            return self.process_cid_image(cand, key, cid, ref)
        if cid:
            return self.process_cid_path_image(cand, key, cid, ref, prior)

        r = self.fetch_image_url(ref)
        self.t["image_via"] = "https"
        if r.status != 200:
            self.finish(cand, key, "failed", error=f"origin_http_{r.status}", source_url=ref)
            return False
        if not looks_like_image(r.body, r.content_type):
            self.finish(cand, key, "failed", nbytes=len(r.body), error="not_image", source_url=ref)
            return False
        try:
            new_cid = ipfs_add(self.args.ipfs_api, r.body,
                               filename=(cand.symbol or "image").replace("/", "_")[:40])
        except Exception as e:  # noqa: BLE001
            self.finish(cand, key, "failed", nbytes=len(r.body), error="ipfs_add:" + str(e)[:120],
                        source_url=ref)
            return False
        self.finish(cand, key, "ok", cid=new_cid, nbytes=len(r.body), source_url=ref)
        return True

    def process_cid_image(self, cand, key, cid, ref):
        w = self.warm_cid(cid, cand.upstream_gateway, timeout=self.args.race_timeout)
        self.t.update(image_ms=w.fetch_ms, pin_ms=w.pin_ms, pin_pending=w.pin_pending, image_via=w.via, image_winner=w.winner)
        if not w.ok:
            self.t["retryable"] = True
            self.finish(cand, key, "failed", cid=cid, error=w.error[:180], source_url=ref)
            return False
        body, ctype = w.body, w.content_type
        if not body:
            lr = self.local_image(cid)
            body, ctype = lr.body, lr.content_type
        if not looks_like_image(body, ctype):
            self.finish(cand, key, "failed", cid=cid, nbytes=len(body), error="not_image", source_url=ref)
            return False
        if w.via == "local":
            self.store.incr("images_local_hit")
        self.finish(cand, key, "ok", cid=cid, nbytes=len(body), source_url=ref)
        return True

    def process_cid_path_image(self, cand, key, cid, ref, prior):
        t0 = time.time()
        if ipfs_present(self.args.ipfs_api, cid):
            if self.engine_pin(cid):
                pass
            else:
                try:
                    ipfs_pin(self.args.ipfs_api, cid)
                except Exception as e:  # noqa: BLE001
                    self.store.incr("repin_errors")
                    log.warning("repin failed cid=%s error=%s", cid, str(e)[:120])
            nbytes = prior[2] if prior else (ipfs_block_size(self.args.ipfs_api, cid) or 0)
            self.t["image_via"] = "local"
            self.finish(cand, key, "ok", cid=cid, nbytes=nbytes, source_url=ref)
            self.store.incr("images_local_hit")
            return True
        use_engine_pin = self.engine_pin(cid)
        pin = None if use_engine_pin else self.start_pin(cid)
        r = self.fetch_ipfs(cid, ref, cand.upstream_gateway)
        self.t.update(image_ms=int((time.time() - t0) * 1000), image_via="http-path", image_winner=r.winner)
        ok, perr = self.wait_managed_pin(use_engine_pin, pin, cid, self.args.pin_wait)
        self.t["pin_ms"] = int((time.time() - t0) * 1000) - self.t["image_ms"]
        if ok:
            lr = r if r.status == 200 and looks_like_image(r.body, r.content_type) else self.local_image(cid, ref)
            if lr.status == 200 and looks_like_image(lr.body, lr.content_type):
                self.finish(cand, key, "ok", cid=cid, nbytes=len(lr.body), source_url=ref)
                return True
        self.t["retryable"] = True
        err = perr if not ok else (r.error or "bad_image")
        self.finish(cand, key, "failed", cid=cid, nbytes=len(r.body), error=err[:180], source_url=ref)
        return False

def retry_delay(args, attempt, retryable):
    """第 attempt 次失败后的等待秒数；None 表示放弃。
    IPFS 内容刚发射时常 404：先按 RETRY_FAST 短间隔重试，再回到 RETRY_DELAY 线性退避。"""
    fast = args.retry_fast if retryable else []
    if attempt <= len(fast):
        return fast[attempt - 1]
    slow = attempt - len(fast)
    if slow <= args.retry_max:
        return args.retry_delay * slow
    return None

def record_latency(cand, t):
    for metric in ("meta_ms", "image_ms", "pin_ms", "ready_ms"):
        if t.get(metric) is not None:
            LATENCY.add(metric + "." + cand.chain, t[metric])
    if t.get("ready_ms") is not None:
        LATENCY.add("ready_ms.source." + cand.source, t["ready_ms"])
    if cand.event_ts and cand.seen_ms:
        LATENCY.add("event_lag_ms.source." + cand.source, cand.seen_ms - cand.event_ts * 1000)

def worker(q, args, store, processor_cls=Processor):
    proc = processor_cls(args, store)

    def retry_later(cand):
        try:
            q.put_nowait(replace(cand, queued_ns=time.monotonic_ns()) if cand.received_ns else cand)
            store.incr("retries_scheduled")
        except queue.Full:
            store.incr("retry_dropped")

    while True:
        cand = q.get()
        t0 = time.time()
        try:
            ok = proc.process(cand)
            t = proc.t
            row = store.token_get(cand.chain, cand.token or cand.key) or {}
            image_row = store.image_row(row.get("image_key") or "") if row else None
            nbytes = image_row[2] if image_row else ""
            image_error = image_row[3] if image_row else ""
            elapsed_ms = int((time.time() - t0) * 1000)
            timing = ("source={} meta_cid={} meta={}/{}/{}ms image={}/{}/{}ms pin_ms={} ready_ms={} "
                      "attempt={}").format(
                cand.source, (t.get("meta_cid") or "-")[:16], t.get("meta_via") or "-",
                t.get("meta_winner") or "-", t.get("meta_ms", "-"), t.get("image_via") or "-",
                t.get("image_winner") or "-", t.get("image_ms", "-"), t.get("pin_ms", "-"),
                t.get("ready_ms", "-"), cand.attempt)
            if ok:
                record_latency(cand, t)
                log.info("image ok chain=%s token=%s symbol=%s cid=%s bytes=%s ms=%d %s",
                         cand.chain, (cand.token or cand.key)[:80], cand.symbol[:40],
                         (row.get("cid") or "")[:16], nbytes, elapsed_ms, timing)
            else:
                n = cand.attempt + 1
                delay = retry_delay(args, n, t.get("retryable", False))
                level = logging.INFO if delay is not None and delay < args.retry_delay else logging.WARNING
                log.log(level, "image failed chain=%s token=%s symbol=%s error=%s ms=%d %s next_retry=%s",
                        cand.chain, (cand.token or cand.key)[:80], cand.symbol[:40],
                        (image_error or row.get("error") or "")[:120], elapsed_ms, timing,
                        "-" if delay is None else f"{delay}s")
                if delay is not None:
                    threading.Timer(delay, retry_later, args=(replace(cand, attempt=n),)).start()
                else:
                    store.incr("gave_up")
        except Exception as e:
            store.incr("worker_errors")
            log.exception("worker error chain=%s token=%s",
                          cand.chain, (cand.token or cand.key)[:80])
            store.image_done("err:" + cand.key, "failed", error=type(e).__name__ + ":" + str(e)[:120])
            store.token_done(cand, "err:" + cand.key, "failed")
        finally:
            q.task_done()

class EarlyRoots:
    """Optional speculative work, independent of the persistent worker queue."""
    def __init__(self, path, api, send=direct_warm, source=None, store=None):
        self.source = source
        self.path, self.api, self.send, self.store = path, api, send, store
        self.lock = threading.Lock()
        self.active = set()
        self.recent = {}

    def offer_with_upstream(self, ref, upstream="", meta=True, kind=None):
        return self.offer(ref, meta=meta, upstream=upstream, kind=kind)

    def offer(self, ref, meta=True, upstream="", kind=None):
        normalized = ref if meta else image_hint(ref)
        cid, tail = split_ipfs_ref(normalized)
        if not self.path or not supported_root(cid) or (meta and tail):
            return False
        key = (meta, decode_cid(cid), tail)
        with self.lock:
            if (key in self.active or len(self.active) >= 4
                    or self.recent.get(key, 0) > time.monotonic()):
                return False
            self.active.add(key)

        def run():
            try:
                target = resolve_image_path(self.path, self.api, normalized)[1] if tail else cid
                kwargs = {"source": self.source} if self.source else {}
                if upstream:
                    kwargs["upstream"] = upstream
                if kind:
                    kwargs["kind"] = kind
                ack = self.send(self.path, self.api, target, MAX_META_BYTES if meta else MAX_IMAGE_BYTES,
                                6.5, **kwargs)
                if ack.status == 200 and meta:
                    try:
                        body = ipfs_cat(self.api, target, MAX_META_BYTES, timeout=3)
                        metadata = json.loads(body.decode("utf-8", "replace"))
                        image = (metadata.get("image") or "").strip() if isinstance(metadata, dict) else ""
                        if self.store is not None:
                            cache_key = cid_identity_key(target)
                            if image and cache_key:
                                self.store.metadata_cached(cache_key, target, image)
                            self.store.incr("early_metadata_image_ok" if image else "early_metadata_image_missing")
                        if image:
                            self.offer(image, meta=False, upstream=upstream)
                    except Exception:
                        if self.store is not None:
                            self.store.incr("early_metadata_parse_failed")
                if not meta and ack.status == 200:
                    with self.lock:
                        if len(self.recent) >= 512:
                            self.recent.pop(next(iter(self.recent)))
                        self.recent[key] = time.monotonic() + 30
            except Exception:
                # Regular fetchd still owns fallback, verification, pin and retries.
                pass
            finally:
                with self.lock:
                    self.active.discard(key)
        try:
            threading.Thread(target=run, daemon=True).start()
        except RuntimeError:
            with self.lock:
                self.active.discard(key)
            return False
        return True

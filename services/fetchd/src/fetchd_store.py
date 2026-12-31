"""SQLite state and the single admission boundary."""
import os
import queue
import sqlite3
import threading
import time
from collections import Counter, OrderedDict
from dataclasses import replace

if __package__:
    from .fetchd_core import (
        Admission, AdmissionFull, KIND_IMAGE, KIND_METADATA, KIND_TOKEN_EVENT, KIND_UNKNOWN,
        TRUST_CONFIRMED, candidate_from_signal, image_key, now_ms, log,
    )
else:
    from fetchd_core import (
        Admission, AdmissionFull, KIND_IMAGE, KIND_METADATA, KIND_TOKEN_EVENT, KIND_UNKNOWN,
        TRUST_CONFIRMED, candidate_from_signal, image_key, now_ms, log,
    )


def env_int(name, default):
    try:
        return int(os.environ.get(name, str(default)))
    except ValueError:
        return default


def env_float(name, default):
    try:
        return float(os.environ.get(name, str(default)))
    except ValueError:
        return default


def env_rate_map(name):
    """Parse 'bucket=rate,bucket=rate' — e.g. 'ipni:speculative=0.5,wantsniff:hint=4'."""
    out = {}
    raw = os.environ.get(name, "")
    for part in raw.split(","):
        part = part.strip()
        if not part or "=" not in part:
            continue
        bucket, _, rate = part.rpartition("=")
        try:
            out[bucket.strip()] = float(rate)
        except ValueError:
            continue
    return out


class Store:
    speculative_hints = None

    def offer_speculative(self, ref, upstream="", meta=True, kind=None):
        if not (self.speculative_hints and ref):
            return False
        offer_upstream = getattr(self.speculative_hints, "offer_with_upstream", None)
        if offer_upstream:
            kwargs = {"meta": meta}
            if kind:
                kwargs["kind"] = kind
            return bool(offer_upstream(ref, upstream, **kwargs))
        return bool(self.speculative_hints.offer(ref, meta=meta))

    def image_hint_ref(self, cand):
        return cand.image_ref or (cand.cid if cand.kind in (KIND_IMAGE, KIND_UNKNOWN) else "")

    def offer_image_ref(self, cand, ref):
        return self.offer_speculative(ref, cand.upstream_gateway, meta=False)

    def offer_image(self, cand, ref=None):
        return self.offer_image_ref(cand, self.image_hint_ref(cand) if ref is None else ref)

    def offer_unknown_ref(self, cand, ref):
        return self.offer_speculative(ref, cand.upstream_gateway, meta=False, kind="unknown")

    def offer_unknown(self, cand, ref=None):
        return self.offer_unknown_ref(cand, self.image_hint_ref(cand) if ref is None else ref)

    def metadata_hint_ref(self, cand):
        if cand.metadata_ref:
            return cand.metadata_ref
        return cand.cid if cand.kind == KIND_METADATA else ""

    def offer_speculative_metadata_ref(self, ref, cand=None):
        upstream = cand.upstream_gateway if cand else ""
        return self.offer_speculative(ref, upstream, meta=True)

    def offer_speculative_metadata(self, cand):
        return self.offer_speculative_metadata_ref(self.metadata_hint_ref(cand), cand)

    def unbound_refs(self, cand):
        refs = []
        for ref, mode in ((self.image_hint_ref(cand), "image"), (self.metadata_hint_ref(cand), "metadata")):
            item = (ref, mode)
            if ref and item not in refs:
                refs.append(item)
        return refs

    def intake_key(self, cand):
        return (cand.chain or "unknown", cand.source or "unknown", cand.kind or "unknown", cand.trust or "unknown")

    def record_intake_lag(self, cand, basis, lag_ms):
        key = self.intake_key(cand) + (basis,)
        with self.intake_lock:
            row = self.intake_lag_stats.setdefault(key, [0, 0])
            row[0] += max(0.0, float(lag_ms or 0))
            row[1] += 1

    def record_admission(self, cand, result):
        key = self.intake_key(cand)
        with self.intake_lock:
            self.intake_result_stats[key + (result.reason,)] += 1

    def admit_unbound_refs(self, cand, refs):
        """Deduplicate and rate-limit unbound work atomically.

        Duplicates never consume rate tokens, and rate-limited references are not
        inserted into the dedupe window, so a later retry can still be admitted.
        """
        if not refs:
            return "ok", []
        source = cand.source or "unknown"
        trust = cand.trust or "unknown"
        arrival_ns = cand.received_ns or time.monotonic_ns()
        now = time.monotonic()
        duplicate_lags = []
        with self.intake_lock:
            while self.unbound_seen and next(iter(self.unbound_seen.values()))[0] <= now:
                self.unbound_seen.popitem(last=False)
            unseen, local = [], set()
            for ref, mode in refs:
                key = image_key(ref) + ":" + mode
                prior = self.unbound_seen.get(key)
                if key in local or (prior and prior[0] > now):
                    self.intake_stats["unbound_duplicate"] += 1
                    duplicate_lags.append((mode, max(0.0, (arrival_ns - (prior[1] if prior else arrival_ns)) / 1e6)))
                    continue
                local.add(key)
                unseen.append((ref, mode, key))
            decision = "ok" if unseen else "duplicate"
            if unseen:
                bucket = source + ":" + trust
                rate = self.unbound_source_rates.get(bucket, self.unbound_rate)
                if bucket in self.unbound_source_rates and rate <= 0:
                    self.intake_stats["unbound_rate_limited"] += 1
                    self.intake_stats["unbound_rate_limited_" + bucket] += 1
                    decision = "rate_limited"
                elif rate > 0:
                    tokens, updated = self.unbound_buckets.get(bucket, (float(self.unbound_burst), now))
                    tokens = min(float(self.unbound_burst), tokens + max(0.0, now - updated) * rate)
                    if tokens < 1.0:
                        self.unbound_buckets[bucket] = (tokens, now)
                        self.intake_stats["unbound_rate_limited"] += 1
                        self.intake_stats["unbound_rate_limited_" + bucket] += 1
                        decision = "rate_limited"
                    else:
                        self.unbound_buckets[bucket] = (tokens - 1.0, now)
            if decision == "ok":
                if self.unbound_dedupe_seconds > 0:
                    expiry = now + self.unbound_dedupe_seconds
                    for _, _, key in unseen:
                        self.unbound_seen[key] = (expiry, arrival_ns)
                        self.unbound_seen.move_to_end(key)
                    while len(self.unbound_seen) > self.unbound_dedupe_entries:
                        self.unbound_seen.popitem(last=False)
                self.intake_stats["unbound_refs_admitted"] += len(unseen)
        for mode, lag_ms in duplicate_lags:
            self.record_intake_lag(cand, mode, lag_ms)
        if decision != "ok":
            return decision, []
        return "ok", [(ref, mode) for ref, mode, _ in unseen]

    def register_source(self, name, spec):
        self.source_specs[name] = spec

    def validate_source_shape(self, cand):
        spec = self.source_specs.get(cand.source)
        return not spec or (cand.kind, cand.trust) in spec.signals

    def register_metadata_prewarmer(self, chain, prewarmer):
        self.metadata_prewarmers[chain] = prewarmer

    def offer_metadata(self, cand):
        prewarmer = self.metadata_prewarmers.get(cand.chain)
        ref = self.metadata_hint_ref(cand)
        return bool(prewarmer and cand.kind == KIND_TOKEN_EVENT and cand.trust == TRUST_CONFIRMED
                    and ref and prewarmer.offer(ref))

    def after_admit(self, cand):
        pass

    def admission_event(self, event, cand, **fields):
        pass

    def _count_tx(self, key, n=1):
        self.db.execute(
            "insert into counters(key,value) values(?,?) on conflict(key) do update set value=value+?",
            (key, n, n))

    def admission(self, q, cand, counter_source=None):
        cand = candidate_from_signal(cand)
        if not cand.received_ns:
            cand = replace(cand, received_ns=time.monotonic_ns())
        result = self._admission(q, cand, counter_source)
        self.record_admission(cand, result)
        return result

    def _admission(self, q, cand, counter_source=None):
        """Validate Signal input, persist dedupe/ownership and enqueue a Candidate atomically."""
        source = cand.source or "unknown"
        if not self.validate_source_shape(cand):
            with self.intake_lock:
                self.intake_stats["source_shape_rejected"] += 1
                self.intake_stats["source_shape_rejected_" + source] += 1
            return Admission(False, "undeclared_source_shape", source, cand.seen_ms or now_ms())
        if cand.trust != TRUST_CONFIRMED:
            refs = self.unbound_refs(cand)
            if not refs:
                return Admission(False, "unbound_no_ref", source, cand.seen_ms or now_ms())
            decision, allowed = self.admit_unbound_refs(cand, refs)
            if decision == "rate_limited":
                return Admission(False, "unbound_rate_limited", source, cand.seen_ms or now_ms())
            if decision == "duplicate":
                return Admission(False, "unbound_duplicate", source, cand.seen_ms or now_ms())
            image_ref = self.image_hint_ref(cand)
            metadata_ref = self.metadata_hint_ref(cand)
            if (image_ref, "image") in allowed:
                image_hint_offered = (self.offer_unknown(cand, image_ref) if cand.kind == KIND_UNKNOWN
                                      else self.offer_image(cand, image_ref))
            else:
                image_hint_offered = False
            metadata_hint_offered = (self.offer_speculative_metadata_ref(metadata_ref, cand)
                                     if (metadata_ref, "metadata") in allowed else False)
            return Admission(False, "unbound_" + cand.trust, source, cand.seen_ms or now_ms(), 0,
                             image_hint_offered, metadata_hint_offered)
        image_hint_offered = self.offer_image(cand)
        metadata_hint_offered = False
        # Transitional timing parity: Solana warms metadata before dedupe;
        # BSC historically waits until token ownership is accepted.
        if cand.chain != "bsc":
            metadata_hint_offered = self.offer_metadata(cand)
        token = (cand.token or cand.key).lower()
        token_key = cand.chain + ":" + token
        event_key = cand.event_key or cand.key or token
        source_key = source + ":" + event_key
        seen_ms = cand.seen_ms or now_ms()
        first_source = source
        first_ms = seen_ms
        lag_ms = 0
        accepted = False
        reason = "duplicate_event"
        try:
            with self.lock, self.db:
                self._count_tx("feed_mints" if cand.chain == "solana" else
                               "bsc_candidates" if cand.chain == "bsc" else cand.chain + "_candidates")
                new_event = self.db.execute("insert or ignore into candidates values(?,?)",
                                            (source_key, int(time.time()))).rowcount
                if new_event:
                    new_token = self.db.execute("insert or ignore into token_sources values(?,?,?)",
                                                (token_key, source, seen_ms)).rowcount
                    if new_token:
                        reason = "first"
                        accepted = True
                        self._count_tx("token_first_" + source)
                        self.token_first_received[token_key] = cand.received_ns
                        self.token_first_received.move_to_end(token_key)
                        while len(self.token_first_received) > 10000:
                            self.token_first_received.popitem(last=False)
                    else:
                        row = self.db.execute(
                            "select first_source,first_ms from token_sources where token_key=?",
                            (token_key,)).fetchone()
                        first_source, first_ms = row
                        lag_ms = max(0, seen_ms - first_ms)
                        first_received = self.token_first_received.get(token_key)
                        if first_received:
                            self.record_intake_lag(cand, "token", max(0.0, (cand.received_ns - first_received) / 1e6))
                        self._count_tx("token_dup_" + source)
                        self._count_tx("token_dup_lag_ms_" + source, lag_ms)
                        self._count_tx("source_race_lag_ms_total", lag_ms)
                        self._count_tx("source_race_lag_count")
                        prior = self.db.execute("select status from tokens where token_key=?",
                                                (token_key,)).fetchone()
                        if first_source != source and prior and prior[0] == "failed":
                            reason = "takeover"
                            accepted = True
                            self._count_tx("token_takeover")
                        else:
                            reason = "duplicate_token"
                            self._count_tx("feed_duplicate")
                    if accepted:
                        self._count_tx((counter_source or source) + "_emitted")
                        self._count_tx(cand.chain + "_admitted")
                        queued = replace(cand, seen_ms=seen_ms, queued_ns=time.monotonic_ns())
                        try:
                            q.put_nowait(queued)
                        except queue.Full:
                            raise AdmissionFull()
                else:
                    self._count_tx("feed_duplicate")
        except AdmissionFull:
            self.incr("queue_dropped")
            self.admission_event("queue_full", cand, source=source, token=token)
            return Admission(False, "queue_full", first_source, first_ms, lag_ms,
                             image_hint_offered, metadata_hint_offered)
        if accepted:
            try:
                self.after_admit(queued)
            except Exception:
                log.exception("post-admission hook failed source=%s token=%s", source, token)
            if cand.chain == "bsc":
                metadata_hint_offered = self.offer_metadata(cand)
        return Admission(accepted, reason, first_source, first_ms, lag_ms,
                         image_hint_offered, metadata_hint_offered)

    def admit(self, q, cand):
        return self.admission(q, cand).accepted

    def __init__(self, path, metadata_cache_entries=10000):
        self.metadata_cache_entries = max(0, int(metadata_cache_entries or 0))
        self.metadata_prewarmers = {}
        self.source_specs = {}
        self.unbound_dedupe_seconds = max(0, env_int("INTAKE_UNBOUND_DEDUPE_SECONDS", 60))
        self.unbound_dedupe_entries = max(1, env_int("INTAKE_UNBOUND_DEDUPE_ENTRIES", 10000))
        self.unbound_rate = max(0.0, env_float("INTAKE_UNBOUND_RATE_PER_SEC", 8))
        # Production evidence (2026-12-29 rc.8 logs): ipni speculative pins are
        # ~96% never-referenced standalone work consuming most pin capacity, so
        # the bucket default is contracted hard; corroboration value survives at
        # low rate, and operators can retune or zero-disable per bucket.
        # The built-in contraction applies only when the operator has not
        # explicitly chosen a global rate; explicit config always wins, and
        # INTAKE_UNBOUND_SOURCE_RATES overrides per bucket either way.
        self.unbound_source_rates = {}
        if "INTAKE_UNBOUND_RATE_PER_SEC" not in os.environ:
            self.unbound_source_rates["ipni:speculative"] = 0.5
        self.unbound_source_rates.update(env_rate_map("INTAKE_UNBOUND_SOURCE_RATES"))
        self.unbound_burst = max(1, env_int("INTAKE_UNBOUND_BURST", 16))
        self.intake_lock = threading.Lock()
        self.unbound_seen = OrderedDict()
        self.unbound_buckets = {}
        self.intake_stats = Counter()
        self.intake_result_stats = Counter()
        self.intake_lag_stats = {}
        self.token_first_received = OrderedDict()
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        with self.lock:
            self.db.executescript("""
            create table if not exists candidates(
              source_key text primary key,
              first_seen integer not null
            );
            create table if not exists images(
              image_key text primary key,
              status text not null,
              cid text,
              bytes integer,
              error text,
              source_url text,
              updated_at integer not null
            );
            create table if not exists tokens(
              token_key text primary key,
              chain text not null,
              token text not null,
              symbol text,
              image_key text,
              cid text,
              status text,
              source_url text,
              updated_at integer not null
            );
            create table if not exists counters(
              key text primary key,
              value integer not null
            );
            create table if not exists token_sources(
              token_key text primary key,
              first_source text not null,
              first_ms integer not null
            );
            create table if not exists metadata_cache(
              cache_key text primary key,
              image_ref text not null,
              meta_cid text not null,
              updated_at integer not null
            );
            create index if not exists metadata_cache_updated on metadata_cache(updated_at);
            """)
            cols = {r[1] for r in self.db.execute("pragma table_info(tokens)")}
            for col, typ in (("meta_cid", "text"), ("meta_status", "text"), ("ready_ms", "integer")):
                if col not in cols:
                    self.db.execute(f"alter table tokens add column {col} {typ}")
            self.db.commit()

    def token_first_seen(self, chain, token, source, seen_ms):
        """跨来源按 token 去重。返回 (是否首见, 首个来源, 首见毫秒)。"""
        token_key = chain + ":" + token.lower()
        with self.lock:
            row = self.db.execute("select first_source,first_ms from token_sources where token_key=?",
                                  (token_key,)).fetchone()
            if row:
                return False, row[0], row[1]
            self.db.execute("insert into token_sources(token_key,first_source,first_ms) values(?,?,?)",
                            (token_key, source, seen_ms))
            self.db.commit()
            return True, source, seen_ms

    def candidate_seen(self, key):
        with self.lock:
            row = self.db.execute("select 1 from candidates where source_key=?", (key,)).fetchone()
            if row:
                return True
            self.db.execute("insert into candidates(source_key, first_seen) values(?,?)",
                            (key, int(time.time())))
            self.db.commit()
            return False

    def metadata_image(self, cache_key):
        if not cache_key or self.metadata_cache_entries < 1:
            return ""
        with self.lock:
            row = self.db.execute("select image_ref from metadata_cache where cache_key=?", (cache_key,)).fetchone()
            if not row:
                return ""
            self.db.execute("update metadata_cache set updated_at=? where cache_key=?", (time.time_ns(), cache_key))
            self.db.commit()
            return row[0]

    def metadata_cached(self, cache_key, meta_cid, image_ref):
        if not cache_key or not image_ref or len(image_ref) > 2048 or self.metadata_cache_entries < 1:
            return False
        with self.lock:
            self.db.execute(
                "insert into metadata_cache(cache_key,image_ref,meta_cid,updated_at) values(?,?,?,?)"
                " on conflict(cache_key) do update set image_ref=excluded.image_ref,"
                " meta_cid=excluded.meta_cid,updated_at=excluded.updated_at",
                (cache_key, image_ref, meta_cid, time.time_ns()))
            excess = self.db.execute("select count(*) from metadata_cache").fetchone()[0] - self.metadata_cache_entries
            if excess > 0:
                self.db.execute("delete from metadata_cache where cache_key in"
                                " (select cache_key from metadata_cache order by updated_at limit ?)", (excess,))
            self.db.commit()
            return True

    def image_row(self, key):
        with self.lock:
            return self.db.execute(
                "select status,cid,bytes,error from images where image_key=?", (key,)).fetchone()

    def image_done(self, key, status, cid="", nbytes=0, error="", source_url=""):
        with self.lock:
            self.db.execute(
                "insert into images(image_key,status,cid,bytes,error,source_url,updated_at)"
                " values(?,?,?,?,?,?,?)"
                " on conflict(image_key) do update set status=excluded.status,cid=excluded.cid,"
                " bytes=excluded.bytes,error=excluded.error,source_url=excluded.source_url,"
                " updated_at=excluded.updated_at",
                (key, status, cid, nbytes, error, source_url, int(time.time())))
            self.db.execute(
                "insert into counters(key,value) values(?,1)"
                " on conflict(key) do update set value=value+1", ("image_" + status,))
            self.db.commit()

    def token_done(self, cand, image_key, status, cid="", source_url="", meta_cid="", meta_status="",
                   ready_ms=None):
        token_key = cand.chain + ":" + (cand.token or cand.key).lower()
        with self.lock:
            self.db.execute(
                "insert into tokens(token_key,chain,token,symbol,image_key,cid,status,source_url,updated_at,"
                "meta_cid,meta_status,ready_ms)"
                " values(?,?,?,?,?,?,?,?,?,?,?,?)"
                " on conflict(token_key) do update set symbol=excluded.symbol,"
                " image_key=excluded.image_key,cid=excluded.cid,status=excluded.status,"
                " source_url=excluded.source_url,updated_at=excluded.updated_at,"
                " meta_cid=coalesce(excluded.meta_cid,tokens.meta_cid),"
                " meta_status=coalesce(excluded.meta_status,tokens.meta_status),"
                " ready_ms=excluded.ready_ms",
                (token_key, cand.chain, cand.token or cand.key, cand.symbol, image_key, cid,
                 status, source_url, int(time.time()), meta_cid or None, meta_status or None, ready_ms))
            self.db.commit()

    def token_get(self, chain, token):
        token_key = chain + ":" + token.lower()
        with self.lock:
            row = self.db.execute(
                "select t.chain,t.token,t.symbol,t.image_key,t.cid,t.status,t.source_url,t.updated_at,"
                "t.meta_cid,t.meta_status,t.ready_ms,s.first_source"
                " from tokens t left join token_sources s on s.token_key=t.token_key"
                " where t.token_key=?", (token_key,)).fetchone()
        if not row:
            return None
        keys = ("chain", "token", "symbol", "image_key", "cid", "status", "source_url", "updated_at",
                "meta_cid", "meta_status", "ready_ms", "first_source")
        return dict(zip(keys, row))

    def recent_images(self, limit=50):
        with self.lock:
            rows = self.db.execute(
                "select image_key,status,cid,bytes,error,source_url,updated_at"
                " from images order by updated_at desc limit ?", (limit,)).fetchall()
        keys = ("image_key", "status", "cid", "bytes", "error", "source_url", "updated_at")
        return [dict(zip(keys, r)) for r in rows]

    def incr(self, key, n=1):
        with self.lock:
            self.db.execute(
                "insert into counters(key,value) values(?,?) on conflict(key) do update set value=value+?",
                (key, n, n))
            self.db.commit()

    def snapshot(self):
        with self.lock:
            counters = dict(self.db.execute("select key,value from counters"))
            imgs = dict(self.db.execute("select status,count(*) from images group by status"))
            with self.intake_lock:
                now = time.monotonic()
                while self.unbound_seen and next(iter(self.unbound_seen.values()))[0] <= now:
                    self.unbound_seen.popitem(last=False)
                intake = dict(self.intake_stats)
                intake["unbound_dedupe_entries"] = len(self.unbound_seen)
                intake["result_stats"] = [
                    dict(chain=key[0], source=key[1], kind=key[2], trust=key[3], reason=key[4], count=value)
                    for key, value in sorted(self.intake_result_stats.items())
                ]
                intake["lag_stats"] = [
                    dict(chain=key[0], source=key[1], kind=key[2], trust=key[3], basis=key[4],
                         total_ms=value[0], count=value[1])
                    for key, value in sorted(self.intake_lag_stats.items())
                ]
            return {"counters": counters, "images": imgs, "intake": intake,
                    "candidates": self.db.execute("select count(*) from candidates").fetchone()[0],
                    "metadata_cache": self.db.execute("select count(*) from metadata_cache").fetchone()[0]}

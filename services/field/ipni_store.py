"""Persistent positive classifications of scanned IPNI entry multihashes.

The watcher scans every advertised sha2-256 multihash exactly once per process.
Token metadata is often uploaded minutes to days before the chain event, so a
long-running watcher can answer later lookups from this store instead of
re-probing the network: a hit admits the image/metadata CID immediately and
frees probe budget for fresh entries. Only positive classifications are
stored; negative or unverified entries stay probe-eligible so a later
republish can still be classified.
"""
import os
import sqlite3
import threading
import time

POSITIVE_KINDS = frozenset(('raw_token_ipfs', 'pb_token_ipfs', 'raw_image', 'pb_image'))


def env_int(name, default, low, high):
    try:
        return max(low, min(high, int(os.getenv(name, str(default)))))
    except ValueError:
        return default


def store_path():
    return os.getenv('INTAKE_IPNI_CLASSIFY_DB', '/data/ipni-classify.db')


def max_entries():
    return env_int('INTAKE_IPNI_CLASSIFY_DB_ENTRIES', 500000, 1024, 50000000)


class ClassifyStore:
    def __init__(self, path, cap=None):
        self.cap = cap or max_entries()
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=5)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS entries('
                        'mh BLOB PRIMARY KEY,kind TEXT NOT NULL,image TEXT,updated REAL NOT NULL)')
        self.pending_evict = 0
        self.pending_commit = 0

    def flush(self):
        with self.lock:
            if self.pending_commit:
                self.pending_commit = 0
                self.db.commit()

    def _commit_soon(self):
        self.pending_commit += 1
        if self.pending_commit >= 64:
            self.pending_commit = 0
            self.db.commit()

    def lookup(self, mh):
        now = time.time()
        with self.lock:
            row = self.db.execute('SELECT kind,image FROM entries WHERE mh=?', (mh,)).fetchone()
            if not row:
                return None
            self.db.execute('UPDATE entries SET updated=? WHERE mh=?', (now, mh))
            self._commit_soon()
            return row[0], row[1] or ''

    def record(self, mh, kind, image=''):
        if kind not in POSITIVE_KINDS:
            return
        now = time.time()
        with self.lock:
            self.db.execute('INSERT OR REPLACE INTO entries(mh,kind,image,updated) VALUES(?,?,?,?)',
                            (mh, kind, image or '', now))
            self.pending_evict += 1
            if self.pending_evict >= 512:
                self.pending_evict = 0
                excess = self.db.execute('SELECT COUNT(*) FROM entries').fetchone()[0] - self.cap
                if excess > 0:
                    self.db.execute('DELETE FROM entries WHERE mh IN '
                                    '(SELECT mh FROM entries ORDER BY updated ASC LIMIT ?)', (excess,))
            self._commit_soon()

    def close(self):
        with self.lock:
            if self.pending_commit:
                self.pending_commit = 0
                self.db.commit()
            self.db.close()

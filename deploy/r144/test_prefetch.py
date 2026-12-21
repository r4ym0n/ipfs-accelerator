import threading
import pytest
import prefetch as p
from analyze import report


URL = "https://j7m.io/public/example"


def test_bounds_and_merge():
    now = [1]
    gate = threading.Event()
    calls = []
    def loader(ref):
        calls.append(ref)
        assert gate.wait(2)
        return p.Asset(b"{}", b"img")
    h = p.Hints(loader, lambda: now[0])
    try:
        assert h.offer("mintA", URL)
        assert not h.offer("mintA", URL)
        assert h.take("mintA", URL) is None
        assert h.offer("mintB", URL)
        assert not h.offer("mintC", URL)
        gate.set()
        for _,f in h.jobs.values():
            f.result(1)
        assert h.take("mintA", URL).image == b"img"
        assert h.take("mintA", URL+"2") is None
        assert h.take("mintC", URL) is None
        now[0] += 3
        assert h.take("mintA", URL) is None
        assert len(calls) == 2
    finally:
        gate.set()
        h.close()


@pytest.mark.parametrize("bad", ["http://j7m.io/a","https://127.0.0.1/a",
    "https://j7m.io/a?x=y","https://j7m.io/../x","https://j7m.io.example/a"])
def test_rejected_before_fetch(bad):
    with pytest.raises(ValueError):
        p.Hints.key("mint", bad)


def test_image_guard(monkeypatch):
    calls = []
    def get(*args):
        calls.append(args)
        return b'{"image":"https://127.0.0.1/a"}'
    monkeypatch.setattr(p.httpsleg, "get", get)
    with pytest.raises(ValueError):
        p.fetch(URL)
    assert len(calls)==1


def test_failed_hint_fallback():
    h = p.Hints(lambda ref: 1/0)
    try:
        assert h.offer("mint", URL)
        assert h.take("mint", URL, 20) is None
    finally:
        h.close()


def test_stats():
    r = report([dict(ok=True, metadata_end=190,logo_start=191,logo_end=200),{}])
    assert r["events"]==2 and r["ok"]==1 and r["leads"][0]==0 and r["leads"][100]==1


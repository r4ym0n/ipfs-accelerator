"""R252 chain-event and metadata/image CID observer.

Reuses the public feed decoding and metadata resolution from R249, but omits
IPNI scanning and BSC pending mempool collection.  Output is JSONL suitable for
exact correlation with the Go Bitswap want observer.
"""
import asyncio
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/research/rounds/r249")
sys.path.insert(0, ROOT + "/services/fetchd/src")

import observe_active_perception as ap  # noqa: E402


class NullMetadataFetcher:
    def submit(self, *_args):
        return

    class _Pool:
        def shutdown(self, **_kwargs):
            return

    pool = _Pool()


async def run(seconds, outpath, no_metadata=False):
    ap.OUT = ap.locked_output(outpath)
    meta_fetcher = NullMetadataFetcher() if no_metadata else ap.MetadataFetcher()
    end = time.monotonic() + seconds
    ap.emit({"kind": "start", "t": time.time(), "seconds": seconds,
             "mode": "events-only" if no_metadata else "events-metadata-only"})

    def task(name, factory):
        return asyncio.create_task(ap.reconnecting(name, end, factory))

    tasks = [
        task("pumpdev", lambda e: ap.watch_pump(
            "pumpdev", "wss://pumpdev.io/ws", e, meta_fetcher)),
        task("pumpportal", lambda e: ap.watch_pump(
            "pumpportal", "wss://pumpportal.fun/api/data", e, meta_fetcher)),
        task("bsc-wss-publicnode", lambda e: ap.watch_bsc_logs(
            "bsc-wss-publicnode", "wss://bsc-rpc.publicnode.com", e, meta_fetcher)),
        task("bsc-wss-drpc", lambda e: ap.watch_bsc_logs(
            "bsc-wss-drpc", "wss://bsc.drpc.org", e, meta_fetcher)),
        task("shrine-bnb", lambda e: ap.watch_shrine(e, meta_fetcher)),
    ]
    try:
        await asyncio.sleep(seconds)
    finally:
        for item in tasks:
            item.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        meta_fetcher.pool.shutdown(wait=True, cancel_futures=False)
        ap.emit({"kind": "end", "t": time.time()})
        ap.OUT.close()


def main():
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 600
    outpath = sys.argv[2] if len(sys.argv) > 2 else "runs/r252/meme-events.jsonl"
    no_metadata = len(sys.argv) > 3 and sys.argv[3] == "--no-metadata"
    asyncio.run(run(seconds, outpath, no_metadata))


if __name__ == "__main__":
    main()

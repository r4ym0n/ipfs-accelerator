"""Small public-endpoint subscription capability probe for R249."""
import asyncio
import json
import sys
import time

import websockets

PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"


async def rpc_call(ws, idx, method, params):
    await ws.send(json.dumps({"jsonrpc": "2.0", "id": idx, "method": method, "params": params}))
    return json.loads(await asyncio.wait_for(ws.recv(), 8))


async def probe_evm_pending(url):
    row = {"kind": "pending_probe", "chain": "bsc", "url": url, "t": time.time()}
    try:
        async with websockets.connect(url, open_timeout=8) as ws:
            ack = await rpc_call(ws, 1, "eth_subscribe", ["newPendingTransactions"])
            row["ack"] = ack
            row["supported"] = bool(ack.get("result"))
            if ack.get("result"):
                unsub = await rpc_call(ws, 2, "eth_unsubscribe", [ack["result"]])
                row["unsubscribed"] = bool(unsub.get("result"))
    except Exception as exc:
        row["error"] = type(exc).__name__
    return row


async def probe_solana_logs(url):
    row = {"kind": "logs_probe", "chain": "solana", "url": url, "t": time.time()}
    try:
        async with websockets.connect(url, open_timeout=8, max_size=65536) as ws:
            ack = await rpc_call(ws, 1, "logsSubscribe", [
                {"mentions": [PUMP_PROGRAM]}, {"commitment": "processed"},
            ])
            row["ack"] = ack
            row["supported"] = "result" in ack
            if "result" in ack:
                unsub = await rpc_call(ws, 2, "logsUnsubscribe", [ack["result"]])
                row["unsubscribed"] = bool(unsub.get("result"))
    except Exception as exc:
        row["error"] = type(exc).__name__
    return row


async def main(outpath):
    probes = [
        probe_evm_pending("wss://bsc-rpc.publicnode.com"),
        probe_evm_pending("wss://bsc.drpc.org"),
        probe_solana_logs("wss://api.mainnet-beta.solana.com"),
        probe_solana_logs("wss://solana-rpc.publicnode.com"),
        probe_solana_logs("wss://solana.drpc.org"),
    ]
    with open(outpath, "w", encoding="utf-8") as out:
        for row in await asyncio.gather(*probes):
            out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
            print(json.dumps(row, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "runs/r249/subscription-support.jsonl"))

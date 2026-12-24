"""Post-process confirmed BSC events with public transaction calldata."""
import concurrent.futures
import json
import sys
import time
from collections import Counter


import importlib.util
from pathlib import Path

obs_path = Path(__file__).with_name("observe_active_perception.py")
spec = importlib.util.spec_from_file_location("r249_obs", obs_path)
obs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(obs)

RPCS = ["https://bsc-rpc.publicnode.com", "https://bsc.drpc.org"]


def load_jobs(inp):
    jobs = {}
    for line in open(inp, encoding="utf-8"):
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("kind") != "event" or row.get("chain") != "bsc" or not row.get("tx"):
            continue
        tx = row["tx"].lower()
        job = jobs.setdefault(tx, {"tx": row["tx"], "tokens": set(), "metadata_cids": set(), "sources": set()})
        if row.get("token"):
            job["tokens"].add(row["token"])
        if row.get("metadata_cid"):
            job["metadata_cids"].add(row["metadata_cid"])
        if row.get("source"):
            job["sources"].add(row["source"])
    return jobs


def fetch_tx(rpc, tx):
    import requests
    payload = {"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionByHash", "params": [tx]}
    reply = requests.post(rpc, json=payload, timeout=10).json()
    return reply.get("result")


def inspect(item):
    tx, job = item
    row = {"kind": "bsc_calldata", "tx": tx, "tokens": sorted(job["tokens"]),
           "event_metadata_cids": sorted(job["metadata_cids"]), "sources": sorted(job["sources"])}
    for attempt in range(len(RPCS) * 2):
        rpc = RPCS[attempt % len(RPCS)]
        try:
            txobj = fetch_tx(rpc, tx)
            if not txobj:
                raise ValueError("missing transaction")
            inp = txobj.get("input") or ""
            plaintext = obs.extract_ipfs_texts(inp)
            row.pop("error", None)
            row.update({
                "to": txobj.get("to"), "method": inp[:10], "input_bytes": max(0, len(inp) // 2 - 1),
                "plaintext_cids": plaintext,
                "exact_metadata_in_calldata": bool(set(plaintext) & job["metadata_cids"]),
                "direct_to_portal": (txobj.get("to") or "").lower() == obs.fetchd.FLAP_PORTAL.lower(),
                "rpc": rpc,
            })
            return row
        except Exception as exc:
            row["error"] = type(exc).__name__
            time.sleep(0.2 * (attempt + 1))
    return row


def main(inp, out_jsonl, out_summary):
    jobs = load_jobs(inp)
    rows = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for row in pool.map(inspect, sorted(jobs.items())):
            rows.append(row)
    with open(out_jsonl, "w", encoding="utf-8") as out:
        for row in rows:
            out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    by_method = Counter()
    exact_by_method = Counter()
    direct_to_portal = 0
    errors = Counter()
    for row in rows:
        if row.get("error"):
            errors[row["error"]] += 1
            continue
        method = row.get("method") or "unknown"
        by_method[method] += 1
        exact_by_method[method] += int(bool(row.get("exact_metadata_in_calldata")))
        direct_to_portal += int(bool(row.get("direct_to_portal")))
    summary = {
        "tx_total": len(rows), "errors": dict(errors),
        "method_counts": dict(by_method), "exact_metadata_counts": dict(exact_by_method),
        "plaintext_exact_tx": sum(1 for r in rows if r.get("exact_metadata_in_calldata")),
        "plaintext_any_cid_tx": sum(1 for r in rows if r.get("plaintext_cids")),
        "direct_to_portal_tx": direct_to_portal,
    }
    with open(out_summary, "w", encoding="utf-8") as out:
        json.dump(summary, out, indent=2, sort_keys=True)
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])

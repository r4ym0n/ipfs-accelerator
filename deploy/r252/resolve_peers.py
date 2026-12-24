"""Resolve candidate peer IDs through an isolated Kubo routing API."""
import ipaddress
import json
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests


def public_ip4(addr):
    parts = addr.split("/")
    if len(parts) < 4 or parts[1] != "ip4":
        return False
    try:
        ip = ipaddress.ip_address(parts[2])
    except ValueError:
        return False
    return not (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_unspecified)


def score_addr(addr):
    if "/p2p-circuit" in addr or "/certhash" in addr or "/webtransport" in addr:
        return 9
    if public_ip4(addr) and "/tcp/" in addr and "/ws" not in addr:
        return 0
    if public_ip4(addr) and "/udp/" in addr and "quic-v1" in addr:
        return 1
    if addr.startswith("/dns4/") and "/tcp/" in addr and "/ws" not in addr:
        return 2
    if public_ip4(addr) and "/tcp/" in addr:
        return 3
    return 9


def findpeer(api, target):
    try:
        response = requests.post(api + "/api/v0/routing/findpeer", params={"arg": target}, stream=True, timeout=(3, 45))
        response.raise_for_status()
        rows = []
        for line in response.iter_lines(decode_unicode=True):
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
    except Exception as exc:
        return {"peer": target, "error": type(exc).__name__}
    final = next((row for row in reversed(rows) if row.get("Type") == 2), None)
    if not final:
        return {"peer": target, "error": "not_found", "rows": len(rows)}
    match = next((item for item in final.get("Responses") or [] if item.get("ID") == target), None)
    if not match:
        return {"peer": target, "error": "target_missing", "rows": len(rows)}
    addrs = sorted(set(match.get("Addrs") or []), key=score_addr)
    addrs = [a for a in addrs if score_addr(a) < 9][:3]
    return {"peer": target, "addrs": addrs, "all_addrs": len(match.get("Addrs") or []),
            "multiaddrs": [a + "/p2p/" + target for a in addrs]}


def main():
    if len(sys.argv) < 4:
        raise SystemExit("usage: resolve_peers.py API peers.txt out.json")
    api, peerfile, outpath = sys.argv[1:4]
    peers = [x.strip() for x in open(peerfile, encoding="utf-8") if x.strip() and not x.startswith("#")]
    results = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {pool.submit(findpeer, api, peer): peer for peer in peers}
        for future in as_completed(futures):
            results.append(future.result())
    results.sort(key=lambda x: peers.index(x["peer"]))
    with open(outpath, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, sort_keys=True)
        f.write("\n")
    print(json.dumps({"resolved": sum(bool(x.get("multiaddrs")) for x in results), "total": len(results)}, sort_keys=True))
    print(",".join(addr for row in results for addr in row.get("multiaddrs") or []))


if __name__ == "__main__":
    main()

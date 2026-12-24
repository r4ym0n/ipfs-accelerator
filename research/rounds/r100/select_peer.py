from stats import *
def public_peer(s):
    m=re.fullmatch('/ip4/([0-9.]+)/tcp/4001/p2p/([1-9A-HJ-NP-Za-km-z]{40,65})',s)
    if not m:return False
    ip=ipaddress.ip_address(m[1])
    return ip.is_global and not ip.is_multicast
if __name__=='__main__':
    d=Path(sys.argv[1])
    i=scores(d)
    if i is None:raise SystemExit('no eligible peer')
    plan=json.loads((d.parent/'plan.json').read_text())
    peers=plan['targets'][:2]+[plan['targets'][i]]
    assert public_peer(peers[-1])
    assert ','.join(peers[:2]) in Path('cmd/accelerator/main.go').read_text()
    import shlex
    Path('runs/r105/third.sh').write_text('#!/bin/sh\nexec /opt/lab92/acceleratord -peers '+shlex.quote(','.join(peers))+' "$@"\n')

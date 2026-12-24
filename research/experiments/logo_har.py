"""Aggregate image responses from local HAR. Never print URLs or identities."""
import base64, json, glob, collections, re, urllib.parse as u, statistics
cid = re.compile(r'Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56}')
for file in sorted(glob.glob("*.har")):
    groups = collections.defaultdict(list)
    entries=json.load(open(file))['log']['entries']
    board=set()
    for e in entries:
        url=u.urlsplit(e['request']['url'])
        if url.hostname=='bnb.taxed.fun' and url.path.startswith('/v3/board') and e['response']['status']==200:
            c=e['response']['content']
            body=base64.b64decode(c['text']) if c.get('encoding')=='base64' else c['text']
            if not body: continue
            board.update(r['coin'].get('image') for r in json.loads(body)['items'])
    for e in entries:
        res = e['response']
        c = res['content']
        mime = c['mimeType'].split(';')[0]
        if not mime.startswith('image/') or res['status'] != 200:
            continue
        url = u.urlsplit(e['request']['url'])
        params = u.parse_qs(url.query)
        src = params.get('url', [''])[0]
        match = cid.search(src)
        if not match or url.hostname not in ('flap.sh','wsrv.nl','launch-img-proxy-v1.raydium.io'):
            continue
        suffix = u.urlsplit(src[match.end():]).path.strip('/')
        k = (file,url.hostname,url.path=='/_next/image',params.get('w',[''])[0],
             params.get('h',[''])[0],params.get('q',[''])[0],mime,bool(suffix))
        groups[k].append((match.group(), c['size'],round(e['time'])))
    for key,rows in groups.items():
        if len(rows)>=2:
            print(*key,len(board & {r[0] for r in rows}), len(rows),len(set(r[0] for r in rows)),statistics.median(r[1] for r in rows),statistics.median(r[2] for r in rows))

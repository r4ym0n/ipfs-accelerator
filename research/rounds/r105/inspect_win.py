from compare import *
for d in map(Path,sys.argv[1:]):
    rows=read(d/'third/demand/peer.jsonl');users=read(d/'events.jsonl')
    for r in rows:
        if r.get('result')=='block' and r['peer'].startswith('12D3KooWPudrX'):
            c=r['cid']
            print(c[:12],[(x.get('peer','')[:10],x.get('result'),x.get('us')) for x in rows if x.get('cid')==c])
            print('published',[(x['root'][:14],x['size']) for x in rows if x.get('put')==c])
            roots={x['root'] for x in rows if x.get('put')==c}|{c}
            for u in users:
                if u['kind']=='user' and (u['meta'] in roots or u.get('image') in roots):print(u['arm'],u['token'][:8],u['meta'] in roots,u.get('metadata_end'),u.get('logo_end'))
    for u in users:
        if u['kind']=='user' and not u['ok']:print('failure',u['step'],u['error'])

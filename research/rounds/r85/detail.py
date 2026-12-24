from stats import *
def detail(d):
    users=[x for x in load(d/'events.jsonl') if x['kind']=='user']
    for a in sorted({x['arm'] for x in users}):
        group=[x for x in users if x['arm']==a]
        rows=[x for x in group if x['ok']]
        print(a,'unique',len({x['meta'] for x in group}),len({x['image'] for x in rows}))
        for role in ('metadata','logo'):
            print(role,'stage',pct([x[role+'_end']-x[role+'_start'] for x in rows]),'body',pct([x[role+'_end']-x[role+'_first'] for x in rows]))
        for x in group:
            if not x['ok'] or x['total']>2500:print(x['token'][:8],x['step'],x.get('metadata_end'),x.get('logo_first'),x['total'])
        if a=='later':
            first={r['token']:r for r in users if r['arm']=='single'}
            for y in rows:
                if y.get('logo_written') and y.get('logo_flight')=='join_demand':
                    x=first[y['token']]
                    print(y['token'][:8],y['logo_age'],y['logo_written'],y['logo_bytes'],round(x['logo_end']-x['logo_start']),round(y['logo_end']-y['logo_start']),x['logo_sha']==y['logo_sha'])
            continue
        peers=load(d/a/'demand/peer.jsonl')
        for p in sorted(set(x['peer'] for x in peers)):
            stats=Counter()
            for x in peers:
                if x['peer']==p and x['result']=='block':
                    role=next((r for r in ['meta','image'] if any(u.get(r)==x['cid'] for u in group)),'child')
                    stats[role]+=1
            print(p[:6],stats)
if __name__=='__main__':
    for d in sys.argv[1:]:detail(Path(d))

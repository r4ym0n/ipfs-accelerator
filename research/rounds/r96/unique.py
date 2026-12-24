from summary import *
def unique(d):
    rows=list(map(json.loads,(d/'events.jsonl').read_text().splitlines()))
    groups={a:{x['token']:x for x in rows if x.get('arm')==a and x['kind']=='user'} for a in ['base','race']}
    b,r=groups.values()
    seen=set();keep=[]
    for k in sorted(b,key=lambda k:b[k]['t0']):
        if not(b[k]['ok'] and r[k]['ok']):continue
        assert b[k]['image']==r[k]['image']
        if b[k]['image'] not in seen:keep.append(k)
        seen.add(b[k]['image'])
    print('first image in common successes',*[score([x[k] for k in keep]) for x in [b,r]])
    for m in ['warm','pool']:
        for i in ['warm','pool']:
            ks=[k for k in r if r[k]['ok'] and r[k]['metadata_winner']==m and r[k]['logo_winner']==i]
            print(m,i,*[score([x[k] for k in ks]) for x in [b,r]])
if __name__=='__main__':unique(Path(sys.argv[1]))

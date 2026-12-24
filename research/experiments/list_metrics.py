import collections,json,sys
from pathlib import Path
from ws_metrics import dist

def report(p):
    rows=list(map(json.loads,p.open()))
    assert rows[-1]['kind']=='end'
    t0=rows[1]['at']
    hints={};imgs={};frames={};pairs={}
    for r in rows:
        if r['kind']=='list' and r['meta'] and r['image']:
            pairs.setdefault(r['meta'],set()).add(r['image'])
            hints.setdefault(r['image'],r['t'])
        if r['kind']=='image_request':
            for c in r['roots']:imgs.setdefault(c,r['at'])
        if r['kind']=='frame':
            for c in r['roots']:frames.setdefault(c,r['t'])
    common=hints.keys()&imgs.keys()
    print(p.name,rows[-1]['counts'])
    print('pairs',len(pairs),'distinct images',len(hints),'ambiguous',sum(len(x)>1 for x in pairs.values()),'image request CIDs',len(imgs),'frame CIDs',len(frames))
    print('first hints',dist(1000*(t-t0) for t in hints.values()),'after 10s',sum(t-t0>10 for t in hints.values()))
    print('overlap',len(common),'list before image request',sum(hints[c]<imgs[c] for c in common),'lead',dist(1000*(imgs[c]-hints[c]) for c in common))

def verify(p):
    rows=list(map(json.loads,p.open()))
    assert rows[-1]['kind']=='end'
    a=[r for r in rows if r['kind']=='user']
    print(p.parent.name,len(a),collections.Counter((r.get('ok'),r.get('match'),r.get('error')) for r in a))
    print('metadata',dist(r['metadata_end'] for r in a if 'metadata_end' in r),'complete',dist(r['logo_end'] for r in a if r['ok']))
if __name__=='__main__':
    for arg in sys.argv[1:]:
        f=Path(arg)
        if f.name=='events.jsonl':verify(f)
        else:report(f)

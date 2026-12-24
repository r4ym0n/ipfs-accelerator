import json,time,sqlite3,collections
from pathlib import Path
import service
def digest(c):
    p=service.f.decode_cid(c or '')
    return '1220'+p[2].hex() if p and p[1]==18 else None
def read(path):
    with path.open() as f:return [json.loads(line) for line in f if line.endswith('\n')]
def evaluate(samples,records):
    groups=collections.defaultdict(collections.Counter)
    matches=[]
    seen=set()
    for x in sorted(samples,key=lambda r:r['t']):
        if x['mh'] in seen:continue
        seen.add(x['mh'])
        g=groups[x['group']]
        g['tested']+=1
        g['read']+=x.get('read',0)
        g['verified']+=int(bool(x.get('verified')))
        g['linked']+=int(bool(x.get('image')))
        g['done']+=int(bool(x.get('done')))
        g['timeout']+=int(x.get('error')=='TimeoutError')
        g['logo_bytes']+=x.get('size',0)
        if not x.get('done'):continue
        rows=records.get(x['mh'],[])
        valid=[(at,token) for at,token,image in rows if image and digest(x['image'])==image]
        if not valid:continue
        at,token=min(valid)
        lead=round(at-x['done'],3)
        g['matched']+=1
        if at>x['done']:g['early']+=1
        matches.append(dict(mint=token,group=x['group'],mh=x['mh'],lead=lead,feed=at,done=x['done']))
    return dict(groups=dict(groups),matches=matches)
def snapshot(root):
    samples=[];windows=[]
    for d in sorted(root.glob('w[0-9][0-9]')):
        if not (d/'live.jsonl').exists():continue
        data=read(d/'live.jsonl')
        samples.extend(x for x in data if 'mh' in x)
        windows.append(dict(name=d.name,n=sum('mh' in x for x in data),finished=bool(data and 'end' in data[-1]),peers=data[0].get('peers') if data else None))
    targets={x['mh'] for x in samples if x.get('done')}
    db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True)
    try:
        rows=db.execute("select t.token,t.meta_cid,t.cid,s.first_ms from tokens t join token_sources s using(token_key) where s.first_source='pumpdev' and t.status='ok'").fetchall()
    finally:db.close()
    records=collections.defaultdict(list)
    for mint,meta,cid,at in rows:
        if len(meta or '')<20:continue
        key=digest(meta)
        if key in targets:records[key].append((at/1000,mint,digest(cid)))
    result=dict(at=time.time(),windows=windows,**evaluate(samples,records))
    temp=root/'latest.tmp'
    temp.write_text(json.dumps(result,indent=2))
    temp.replace(root/'latest.json')
    with (root/'history.jsonl').open('a') as out:print(json.dumps(result),file=out)
    return result
if __name__=='__main__':print(json.dumps(snapshot(Path.cwd())))

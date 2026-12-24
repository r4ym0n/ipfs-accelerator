"""Join by contract first, then image path digest. All times in milliseconds."""
from pathlib import Path
import json,sys,math,statistics
def load(name):
    p=Path('runs/r171/'+name+'.jsonl')
    return list(map(json.loads,p.read_text().splitlines())) if p.exists() else []
for name in sys.argv[1:]:
    browser=load({'fast':'browser2','reuse':'browser3'}.get(name,'browser'))
    ledger=load(name)
    for site in ('four','flap'):
        events=[x for x in ledger if x.get('site')==site and 'event' in x]
        if not events:continue
        records={x['token']:x for x in ledger if x.get('site')==site and 'token' in x}
        print(name,site,len(events),'events',len(records),'finished')
        data=[]
        for e in events:
            r=records.get(e['event'],{})
            ref=r.get('digest') or r.get('id',{}).get('digest')
            item={'ref':ref,'image_ms':r.get('ready'),'full':r.get('full',{}).get('done')}
            if site=='four':
                item.update(id=r.get('id',{}).get('ms'),id_match=r.get('id',{}).get('id_match'),addr=r.get('addr',{}).get('ms'))
                for key in ('id','addr','confirm','later'):
                    k=r.get(key,{})
                    if k.get('bound') and ref and k.get('digest')==ref:
                        item['bound']=k['ms']
                        break
            for b in browser:
                if ref and b.get('site')==site and b.get('token')==e['event'] and b.get('digest')==ref:
                    item.setdefault(b['via'],round((b['at']-e['at'])*1000))
            data.append(item)
        print('different paths',len({d['ref'] for d in data if d['ref']}))
        for key in ('id','id_match','addr','bound','image_ms','full','ws','http'):
            v=[d[key] for d in data if d.get(key) is not None]
            if v:print(key,len(v),v,'all P50',sorted(v+[math.inf]*(len(events)-len(v)))[(len(events)-1)//2])

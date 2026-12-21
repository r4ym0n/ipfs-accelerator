import json,sys,hashlib,collections
from pathlib import Path
root=Path(sys.argv[1])
def key(s):
    return hashlib.sha256(s.encode()).hexdigest()[:24]
live={}
for x in map(json.loads,open(root/'events.jsonl')):
    if x['kind']=='event':live[x['key']]=[x['ts'],x['token']]
    if x['kind']=='removed':live.pop(x['key'],None)
    if x['kind']=='result' and x['key'] in live:live[x['key']].append(x)
for k,row in live.items():
    t,token=row[:2]
    x=row[2] if len(row)>2 else {}
    def arm(name):
        a=x.get(name,{})
        return [a.get('ms') if a.get('stage')=='done' and a['ms']<=5000 else None,a.get('meta',{}).get('sha'),a.get('image',{}).get('sha')]
    print(json.dumps([key(k+token),t,arm('A'),arm('B')]))

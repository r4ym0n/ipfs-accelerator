from pathlib import Path
import json,sys
def analyze_stream(rows):
    assert next(x['code'] for x in rows if x['kind']=='exit')==0
    folder=Path(next(x['folder'] for x in rows if x['kind']=='browser'))
    assert folder.parent==Path(__file__).resolve().parents[1]/'runs' and folder.name.startswith('nats-page-')
    frames=list(map(json.loads,open(folder/'events.jsonl')))
    observed=[x for x in frames if x['kind']=='stream']
    roots=set(k for x in observed for k in x['roots'])
    chain={x['token']:x for x in rows if x['kind']=='chain'}
    users={x['token']:x for x in rows if x['kind']=='user'}
    assert {k for k,v in chain.items() if v['meta']}==users.keys()
    earlier=list(map(json.loads,open(folder.parent/'logo-keep-y15qlokn/events.jsonl')))
    page=next(x['page'] for x in frames if x['kind']=='navigation').split('/')[-1]
    ref=next(x for x in earlier if x.get('token')==page and x['kind']=='user' and x['ok'])
    print('page',folder.name,'stream frames with roots',len(observed),'roots',len(roots),'page meta/image',ref['meta'] in roots,ref['image'] in roots)
    print('events',len(chain),'root',len(users),'known image',sum('image' in x for x in users.values()),'loaded',sum(x['ok'] for x in users.values()))
    print('matched metadata',sum(x['meta'] in roots for x in users.values()),'images',sum(x.get('image') in roots for x in users.values()))
    print('target topics',sum(x['kind']=='hint' for x in frames))
    print('counts',next(x['counts'] for x in frames if x['kind']=='counts'))
if __name__=='__main__':analyze_stream(list(map(json.loads,open(sys.argv[1]))))

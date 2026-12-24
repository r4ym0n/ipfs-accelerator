from pathlib import Path
import json,re,time,urllib.request,sys,collections
def examine(c):
    assert re.fullmatch('[a-zA-Z0-9]{40,100}',c)
    req=urllib.request.Request('https://cid.contact/cid/'+c,headers={'User-Agent':'ipfs-accelerator-lab/1.0','Accept':'application/json'})
    start=time.monotonic()
    peers={}
    try:
        with urllib.request.urlopen(req,timeout=6) as res:obj=json.loads(res.read(524288))
        for g in obj.get('MultihashResults') or []:
            for r in g['ProviderResults']:
                p=r['Provider']
                peers[p['ID']]=p.get('Addrs') or []
        status='ok'
    except Exception as e:status=type(e).__name__+str(getattr(e,'code',''))
    return dict(cid=c,status=status,peers=peers,ms=round(1000*(time.monotonic()-start)))
def main(paths):
    dest=Path('runs/r98/index.jsonl')
    done={r['cid'] for r in map(json.loads,dest.read_text().splitlines())} if dest.exists() else set()
    with dest.open('a') as f:
        for d in paths:
            for r in map(json.loads,(d/'events.jsonl').read_text().splitlines()):
                if not r.get('ok'):continue
                for c in [r['meta'],r['image']]:
                    if c in done:continue
                    x=examine(c)
                    print(json.dumps(x),file=f,flush=True);done.add(c)
                    if x['status'] in ['HTTPError403','HTTPError429']:return
                    time.sleep(.18)
    rows=list(map(json.loads,dest.read_text().splitlines()))
    print(len(rows),collections.Counter(x['status'] for x in rows),collections.Counter(p for x in rows for p in x['peers']).most_common(8))
if __name__=='__main__':main(list(map(Path,sys.argv[1:])))

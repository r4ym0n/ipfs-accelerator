"""Post-window contract verification. Does not rewrite live timestamps."""
import json,sys,time
from watch import lookup,log,BLOCK
def decide(e,row,later):
    if not row or row.get('token')!=e['event']:return 'unavailable'
    x=row.get('id',{})
    if not x.get('id_match') or not x.get('digest'):return 'unavailable'
    if x.get('address_present') and not x.get('bound'):return 'conflict'
    if not later.get('bound'):return 'pending'
    if later.get('digest')!=x['digest']:return 'conflict'
    if not row.get('full',{}).get('done'):return 'no_bytes'
    return 'confirmed'
def main():
    reuse=sys.argv[1:]==['reuse']
    rows=list(map(json.loads,open('runs/r171/'+('reuse' if reuse else 'fast')+'.jsonl')))
    browser=list(map(json.loads,open('runs/r171/'+('browser3' if reuse else 'browser2')+'.jsonl')))
    for e in rows:
        if 'event' not in e:continue
        token=e['event']
        row=next((x for x in rows if x.get('token')==token),{})
        y,_=lookup(time.monotonic(),token,e['ref'],'addr') if not BLOCK.is_set() else ({},None)
        x=row.get('id',{})
        signals=[round((b['at']-e['at'])*1000) for b in browser if b.get('site')=='four' and b.get('token')==token and b.get('via')=='ws' and b.get('digest')==x.get('digest')]
        log(dict(token=token,request_id=e['ref'],state=decide(e,row,y),path=x.get('ms'),read=row.get('full',{}).get('read'),decoded=row.get('full',{}).get('done'),ws=min(signals,default=None),after=round(time.time()-e['at'],2)))
        time.sleep(.35)
if __name__=='__main__':main()

"""Probe bounded public raw blocks for position/type analysis. No payload logging."""
import http.client,json,sys,time
from pathlib import Path
sys.path.insert(0,'services/fetchd/src');sys.path.insert(0,'services/field');sys.path.insert(0,'research/rounds/r128');sys.path.insert(0,'research/rounds/r129')
import probe

def load(path):
    pages=[]
    seen_pages=set()
    for line in Path(path).open():
        r=json.loads(line)
        if r.get('kind')=='page' and r.get('key') not in seen_pages:
            seen_pages.add(r['key'])
            pages.append(r)
    return pages

def run(path,out_path,max_pages=80,pause=.18):
    pages=load(path)[:max_pages]
    order=[]
    for pi,p in enumerate(pages):
        for pos,mh in enumerate(p['mh']):
            order.append((mh,pi,pos,len(p['mh']),p['key'],p.get('ad'),p.get('t')))
    uniq={x[0] for x in order}
    results={}
    h=None
    with open(out_path,'w') as out:
        out.write(json.dumps({'kind':'start','pages':len(pages),'entries':len(order),'unique':len(uniq)})+'\n')
        for i,mh in enumerate(sorted(uniq)):
            if h is None:
                h=http.client.HTTPSConnection('gateway-v3.pinata.cloud',timeout=4)
            x=probe.test(h,mh,'r244-all',time.time())
            if x.get('status') in (401,403,429) or 'error' in x:
                try:h.close()
                except Exception:pass
                h=None
            results[mh]=x
            slim={k:x.get(k) for k in ('status','verified','kind','image','read','ms','error') if k in x}
            block_kind=slim.pop('kind',None)
            out.write(json.dumps({'kind':'probe','block_kind':block_kind,'mh':mh,**slim},sort_keys=True)+'\n')
            out.flush()
            if x.get('status') in (401,403,429):
                break
            time.sleep(pause)
        for mh,pi,pos,size,key,ad,t in order:
            x=results.get(mh,{})
            row={'kind':'entry','ad':ad,'page':key,'page_index':pi,'pos':pos,'page_size':size,'mh':mh,'page_t':t}
            for k in ('status','verified','kind','image','read','ms','error'):
                if k in x:row['block_'+k]=x[k]
            out.write(json.dumps(row,sort_keys=True)+'\n')
        out.write(json.dumps({'kind':'end','probed':len(results)})+'\n')
if __name__=='__main__':
    run(sys.argv[1],sys.argv[2],int(sys.argv[3]) if len(sys.argv)>3 else 80)

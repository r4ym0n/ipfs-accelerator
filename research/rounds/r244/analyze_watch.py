"""Summarize paired PumpPortal/IPNI observations without exporting payloads."""
import json,sys,collections,statistics
sys.path.insert(0,'services/fetchd/src')
import fetchd

def mh_for(ref):
    cid,tail=fetchd.split_ipfs_ref(ref or '')
    parsed=fetchd.decode_cid(cid) if cid and not tail else None
    if not parsed or parsed[1]!=18 or len(parsed[2])!=32:
        return '',cid,parsed
    return (b'\x12\x20'+parsed[2]).hex(),cid,parsed

def q(xs):
    if not xs:return {}
    xs=sorted(xs)
    def pct(p):return xs[min(len(xs)-1,int((len(xs)-1)*p))]
    return {'n':len(xs),'p50':round(pct(.5),3),'p90':round(pct(.9),3),'min':round(xs[0],3),'max':round(xs[-1],3)}

def main(events_path,ipni_path):
    creates=[];seen_cid=set()
    for line in open(events_path):
        r=json.loads(line)
        if r.get('kind')!='create':continue
        mh,cid,parsed=mh_for(r.get('uri',''))
        if not mh or cid in seen_cid:continue
        seen_cid.add(cid)
        creates.append({'t':r['t'],'mint':r.get('mint'),'cid':cid,'mh':mh,'codec':parsed[0]})
    pages=[];entries={}
    ad_rows=[]
    for line in open(ipni_path):
        r=json.loads(line)
        if r.get('kind')=='page':
            pages.append(r)
            for pos,mh in enumerate(r.get('mh',[])):
                cur=entries.get(mh)
                row=(r['t'],pos,r['key'],r.get('ad'))
                if cur is None or row[0]<cur[0]:entries[mh]=row
        elif r.get('kind')=='ad':ad_rows.append(r)
    rows=[]
    for c in creates:
        hit=entries.get(c['mh'])
        rows.append({**c,'hit':bool(hit),'delta':None if not hit else hit[0]-c['t'],'pos':None if not hit else hit[1]})
    hits=[r['delta'] for r in rows if r['hit']]
    early=[x for x in hits if x<0]
    late=[x for x in hits if x>=0]
    sizes=[len(p.get('mh',[])) for p in pages]
    out={
      'create_events':sum(1 for line in open(events_path) if json.loads(line).get('kind')=='create'),
      'distinct_ipfs_metadata':len(rows),
      'codec_counts':collections.Counter(r['codec'] for r in rows),
      'ipni_pages':len(pages),'ipni_entries_unique':len(entries),'page_size':q(sizes),
      'matched':len(hits),'early':len(early),'late_or_equal':len(late),'unmatched':len(rows)-len(hits),
      'delta_all':q(hits),'delta_early':q(early),'delta_late':q(late),
      'ad_rows':len(ad_rows),'ad_context_equals_entries':sum(bool(r.get('ctx_entry')) for r in ad_rows),
      'hits':rows,
    }
    print(json.dumps(out,indent=2,sort_keys=True,default=list))
if __name__=='__main__':main(sys.argv[1],sys.argv[2])

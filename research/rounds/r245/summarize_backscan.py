"""Enrich IPNI backscan hits with public S3 Last-Modified publication times."""
import base64,datetime,email.utils,json,statistics,sys,urllib.request
HOST='https://production-epr-ipfs-ads.s3.us-east-1.amazonaws.com/'

def lastmod(key):
    req=urllib.request.Request(HOST+key,method='HEAD',headers={'User-Agent':'ipfs-accelerator-lab/1'})
    try:
        with urllib.request.urlopen(req,timeout=5) as r:
            return email.utils.parsedate_to_datetime(r.headers['Last-Modified']).timestamp()
    except Exception:
        return None

def pct(xs,p):
    xs=sorted(xs)
    return round(xs[min(len(xs)-1,int((len(xs)-1)*p))],2) if xs else None

def main(inp,out):
    data=json.load(open(inp))
    keys=sorted({k for h in data['hits'] for k in (h['ad'],h['entries'])})
    times={k:lastmod(k) for k in keys}
    ads={}
    for key in sorted({h['ad'] for h in data['hits']}):
        try:
            with urllib.request.urlopen(urllib.request.Request(HOST+key,headers={'User-Agent':'ipfs-accelerator-lab/1'}),timeout=5) as r:
                ads[key]=json.loads(r.read(1048576))
        except Exception:pass
    for h in data['hits']:
        ad=ads.get(h['ad'],{})
        rawctx=(ad.get('ContextID') or {}).get('/','').get('bytes','') if isinstance(ad.get('ContextID'),dict) else ''
        if rawctx:
            try:h['ad_context_ascii']=base64.b64decode(rawctx+'===').decode('utf-8','replace')
            except Exception:pass
        h['ad_published_epoch']=times.get(h['ad'])
        h['entries_published_epoch']=times.get(h['entries'])
        if h['ad_published_epoch']:
            h['event_minus_ad_published_ms']=round((h['event_t']-h['ad_published_epoch'])*1000,2)
        if h['entries_published_epoch']:
            h['event_minus_entries_published_ms']=round((h['event_t']-h['entries_published_epoch'])*1000,2)
    best={}
    for h in data['hits']:
        if not h.get('ad_published_epoch'):continue
        cur=best.get(h['mint'])
        if not cur or h['ad_published_epoch']<cur['ad_published_epoch']:best[h['mint']]=h
    vals=[h['event_minus_ad_published_ms'] for h in best.values() if 'event_minus_ad_published_ms' in h]
    before=sum(v>0 for v in vals);after=sum(v<=0 for v in vals)
    summary={'targets':data['targets'],'hit_count':data['hit_count'],'target_hits':data['target_hits'],
             'unique_best':len(best),'published_before_event':before,'published_at_or_after_event':after,
             'event_minus_ad_published_ms':{'n':len(vals),'p50':pct(vals,.5),'p90':pct(vals,.9),'min':round(min(vals),2) if vals else None,'max':round(max(vals),2) if vals else None},
             'best':sorted(best.values(),key=lambda x:x['event_t']),'hits':data['hits'],'errors':data['errors'],
             'ads_scanned':data['ads_scanned'],'entry_pages':data['entry_pages']}
    with open(out,'w') as f:json.dump(summary,f,indent=2,sort_keys=True)
    print(json.dumps({k:summary[k] for k in ('targets','target_hits','published_before_event','published_at_or_after_event','event_minus_ad_published_ms')},sort_keys=True))
if __name__=='__main__':
    main(sys.argv[1],sys.argv[2])

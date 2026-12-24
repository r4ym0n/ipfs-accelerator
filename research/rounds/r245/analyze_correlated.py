"""Correlate fresh metadata CIDs with cid.contact scan-status IPNI entry pages."""
import datetime,email.utils,json,sys
sys.path.insert(0,'services/fetchd/src')
import fetchd

def q(xs):
    xs=sorted(xs)
    if not xs:return None
    def at(p):return xs[min(len(xs)-1,int((len(xs)-1)*p))]
    return {'n':len(xs),'p50':round(at(.5),2),'p90':round(at(.9),2),'min':round(xs[0],2),'max':round(xs[-1],2)}

def mhhex(cid):
    parsed=fetchd.decode_cid(cid)
    return (bytes([parsed[1],len(parsed[2])])+parsed[2]).hex() if parsed else ''

def parse_s3_time(txt):
    if not txt:return None
    try:return email.utils.parsedate_to_datetime(txt).timestamp()
    except Exception:return None

def main(routing_path,scan_path,out_path=None):
    rows=[json.loads(x) for x in open(routing_path) if x.strip()]
    scan=[json.loads(x) for x in open(scan_path) if x.strip()]
    creates={r['mint']:r for r in rows if r.get('kind')=='create'}
    results={}
    for kind,label in (('dht_result','dht'),('indexer_result','cidcontact'),('pinata_indexer_result','pinata_indexer')):
        key={'dht_result':'first_provider_ms','indexer_result':'first_index_ms','pinata_indexer_result':'first_pinata_index_ms'}[kind]
        results[label]={r['mint']:r.get(key) for r in rows if r.get('kind')==kind}
    ads={r['ad']:r for r in scan if r.get('kind')=='scan_ad'}
    for ad in ads.values():ad['published_epoch']=parse_s3_time(ad.get('last_modified',''))
    pages=[r for r in scan if r.get('kind')=='scan_page']
    comparisons=[]
    for mint,c in creates.items():
        mh=mhhex(c['cid'])
        hits=[]
        for p in pages:
            if mh in (p.get('mh') or []):
                ad=ads.get(p['ad'],{})
                hits.append({'ad':p['ad'],'page_t':p['t'],'scan_seen_t':ad.get('t'),'published_epoch':ad.get('published_epoch'),
                             'pos':(p.get('mh') or []).index(mh),'page_size':len(p.get('mh') or [])})
        row={'mint':mint,'cid':c['cid'],'codec':fetchd.decode_cid(c['cid'])[0]}
        for label in ('dht','cidcontact','pinata_indexer'):
            if results[label].get(mint) is not None:row[label+'_ms']=results[label][mint]
        if hits:
            pub=[h for h in hits if h.get('published_epoch')]
            earliest_pub=min(pub,key=lambda h:h['published_epoch']) if pub else None
            earliest_scan=min(hits,key=lambda h:h.get('scan_seen_t') or h['page_t'])
            row['scan_hit_count']=len(hits)
            if earliest_pub:
                row['event_minus_entry_published_ms']=round((c['t']-earliest_pub['published_epoch'])*1000,2)
                row['entry_ad']=earliest_pub['ad']
            row['scan_seen_ms']=round(((earliest_scan.get('scan_seen_t') or earliest_scan['page_t'])-c['t'])*1000,2)
        comparisons.append(row)
    vals=[r.get('event_minus_entry_published_ms') for r in comparisons if r.get('event_minus_entry_published_ms') is not None]
    scanvals=[r.get('scan_seen_ms') for r in comparisons if r.get('scan_seen_ms') is not None]
    out={'creates':len(creates),'scan_ads':len(ads),'scan_pages':len(pages),
         'scan_hits':sum('scan_hit_count' in r for r in comparisons),
         'published_before_event':sum(v>0 for v in vals),'published_at_or_after_event':sum(v<=0 for v in vals),
         'scan_seen_before_event':sum(v<0 for v in scanvals),'scan_seen_at_or_after_event':sum(v>=0 for v in scanvals),
         'event_minus_entry_published_ms':q(vals),'scan_seen_ms':q(scanvals),
         'pinata_indexer_ms':q([r['pinata_indexer_ms'] for r in comparisons if 'pinata_indexer_ms' in r]),
         'cidcontact_ms':q([r['cidcontact_ms'] for r in comparisons if 'cidcontact_ms' in r]),
         'dht_ms':q([r['dht_ms'] for r in comparisons if 'dht_ms' in r]),'comparisons':comparisons}
    text=json.dumps(out,indent=2,sort_keys=True)
    if out_path:open(out_path,'w').write(text)
    print(text)
if __name__=='__main__':
    main(sys.argv[1],sys.argv[2],sys.argv[3] if len(sys.argv)>3 else None)

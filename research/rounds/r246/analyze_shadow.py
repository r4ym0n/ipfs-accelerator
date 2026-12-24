"""Summarize R246 multi-chain shadow-prefill measurements."""
import collections,email.utils,json,os,statistics,sys

ROOT=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..'))
sys.path.insert(0,ROOT+'/services/fetchd/src')
import fetchd

def content_key(cid):
    parsed=fetchd.decode_cid(cid or '')
    if not parsed:return ''
    mh=(bytes([parsed[1],len(parsed[2])])+parsed[2]).hex()
    return str(parsed[0])+':'+mh

def median(xs):
    return round(statistics.median(xs),2) if xs else None

def parse_http_date(value):
    if not value:return None
    try:
        dt=email.utils.parsedate_to_datetime(value)
        return dt.timestamp()
    except Exception:return None

def load(path):
    rows=[]
    with open(path) as src:
        for line in src:
            try:rows.append(json.loads(line))
            except ValueError:pass
    return rows

def summarize(rows):
    entries={};probes={};images={};creates=[]
    counts=collections.Counter(r.get('kind') for r in rows)
    scan_lags=[]
    for r in rows:
        if r.get('kind')=='scan_page':
            lm=parse_http_date(r.get('last_modified',''))
            if lm:scan_lags.append((r['t']-lm)*1000)
            for i,mh in enumerate(r.get('mh') or []):
                info={'scan_t':r['t'],'published_t':lm,'ad':r.get('ad'),'page':r.get('page'),'index':i,'entries':r.get('entries'),'n':r.get('n')}
                if mh not in entries:
                    entries[mh]=info
                elif lm and (not entries[mh].get('published_t') or lm<entries[mh]['published_t']):
                    entries[mh]['published_t']=lm
        elif r.get('kind')=='probe_result' and r.get('mh'):
            probes[r['mh']]=r
        elif r.get('kind')=='image_result' and r.get('meta_mh'):
            images[r['meta_mh']]=r
        elif r.get('kind')=='create':
            creates.append(r)
    token=[r for r in probes.values() if r.get('content_kind') in ('raw_token_ipfs','pb_token_ipfs')]
    complete=[r for r in images.values() if r.get('complete')]
    image_by_mh={}
    for result in images.values():
        key=content_key(result.get('image'))
        if key:image_by_mh[key]=result
    correlated=[]
    for c in creates:
        mh=c.get('mh');row={'mint':c.get('mint'),'cid':c.get('cid'),'t':c.get('t'),'mh':mh,'signature':c.get('signature')}
        e=entries.get(mh)
        if e:
            row['entry_scan_delta_ms']=round((e['scan_t']-c['t'])*1000,2)
            row['entry_page_n']=e.get('n');row['entry_page']=e.get('page');row['entry_index']=e.get('index')
            row['entry_before_scan']=e['scan_t']<c['t']
            if row['entry_before_scan']:row['entry_scan_lead_ms']=round((c['t']-e['scan_t'])*1000,2)
            if e.get('published_t'):
                row['entry_publish_delta_ms']=round((e['published_t']-c['t'])*1000,2)
                row['entry_before_publish']=e['published_t']<c['t']
                if row['entry_before_publish']:row['entry_publish_lead_ms']=round((c['t']-e['published_t'])*1000,2)
        p=probes.get(mh)
        if p and p.get('content_kind') in ('raw_token_ipfs','pb_token_ipfs'):
            row['metadata_validated']=True
            row['metadata_validated_t']=p.get('validated_t')
            row['metadata_delta_ms']=round((p.get('validated_t',p.get('done_t',0))-c['t'])*1000,2)
            write_done=p.get('metadata_write_done_t') or p.get('done_t',0)
            row['metadata_write_done_t']=write_done if p.get('metadata_write')=='written' else None
            row['metadata_ready_before']=p.get('metadata_write')=='written' and write_done<c['t']
            if row['metadata_ready_before']:row['metadata_lead_ms']=round((c['t']-write_done)*1000,2)
        im=images.get(mh)
        if not im and p and p.get('image'):
            im=image_by_mh.get(content_key(p['image']))
        if im:
            row['image_attempted']=True
            row['image_done_t']=im.get('done_t')
            row['image_complete']=bool(im.get('complete'))
            row['image_delta_ms']=round((im.get('done_t',0)-c['t'])*1000,2)
            row['image_ready_before']=bool(im.get('complete')) and im.get('done_t',0)<c['t']
            if row['image_ready_before']:row['image_lead_ms']=round((c['t']-im['done_t'])*1000,2)
        correlated.append(row)
    def page_bucket(n):
        if not n:return 'unknown'
        if n<20:return 'lt20'
        if n<100:return '20-99'
        return '100plus'
    all_page_buckets=collections.Counter(page_bucket(e.get('n')) for e in entries.values())
    pre_page_buckets=collections.Counter(page_bucket(r.get('entry_page_n')) for r in correlated if r.get('entry_before_scan'))
    def count(key):return sum(1 for r in correlated if r.get(key))
    leads=lambda key:[r[key] for r in correlated if isinstance(r.get(key),(int,float))]
    errors=collections.Counter(r.get('error') for r in probes.values() if r.get('error'))
    statuses=collections.Counter(str(r.get('status')) for r in probes.values() if r.get('status'))
    kinds=collections.Counter(r.get('content_kind') for r in probes.values() if r.get('verified'))
    return {
      'rows':len(rows),'scan_ads':counts['scan_ad'],'scan_pages':counts['scan_page'],
      'scan_truncated':counts['scan_truncated'],'status_errors':counts['status_error'],'backfill_ads':sum(1 for r in rows if r.get('kind')=='scan_ad' and r.get('depth')),

      'entry_hashes_unique':len(entries),'probes':len(probes),'events':len(creates),'events_unique_metadata':len({r.get('mh') for r in correlated}),
      'probe_statuses':dict(statuses),'probe_errors':dict(errors),'verified_kinds':dict(kinds),
      'token_metadata_validated':len(token),'images_complete':len(complete),
      'scan_lag_ms_p50':median(scan_lags),
      'events_with_entry_before_scan':count('entry_before_scan'),
      'events_with_entry_before_publish':count('entry_before_publish'),
      'events_metadata_ready_before':count('metadata_ready_before'),
      'events_image_ready_before':count('image_ready_before'),
      'unique_metadata_entry_before_scan':len({r.get('mh') for r in correlated if r.get('entry_before_scan')}),
      'unique_metadata_entry_before_publish':len({r.get('mh') for r in correlated if r.get('entry_before_publish')}),
      'unique_metadata_ready_before':len({r.get('mh') for r in correlated if r.get('metadata_ready_before')}),
      'unique_image_ready_before':len({r.get('mh') for r in correlated if r.get('image_ready_before')}),
      'entry_scan_lead_ms_p50':median(leads('entry_scan_lead_ms')),
      'all_entry_page_buckets':dict(all_page_buckets),'pre_entry_page_buckets':dict(pre_page_buckets),
      'entry_publish_lead_ms_p50':median(leads('entry_publish_lead_ms')),
      'metadata_lead_ms_p50':median(leads('metadata_lead_ms')),
      'image_lead_ms_p50':median(leads('image_lead_ms')),
      'probes_per_image_ready_event':round(len(probes)/count('image_ready_before'),2) if count('image_ready_before') else None,
      'correlated':correlated,
    }

def main(path,out=None):
    result=summarize(load(path))
    text=json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(',',':'))
    if out:open(out,'w').write(text+'\n')
    else:print(text)
if __name__=='__main__':main(sys.argv[1],sys.argv[2] if len(sys.argv)>2 else None)

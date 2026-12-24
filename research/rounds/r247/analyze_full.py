"""Summarize R247 full-candidate shadow/copycat measurements."""
import collections,email.utils,json,os,statistics,sys

ROOT=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..'))
sys.path.insert(0,os.path.join(ROOT,'services/fetchd/src'))
import fetchd

def content_key(cid):
    parsed=fetchd.decode_cid(cid or '')
    if not parsed:return ''
    mh=(bytes([parsed[1],len(parsed[2])])+parsed[2]).hex()
    return str(parsed[0])+':'+mh

def median(xs):
    return round(statistics.median(xs),2) if xs else None

def pct(xs,q):
    if not xs:return None
    xs=sorted(xs);return round(xs[min(len(xs)-1,int((len(xs)-1)*q))],2)

def parse_http_date(value):
    if not value:return None
    try:return email.utils.parsedate_to_datetime(value).timestamp()
    except Exception:return None

def load(path):
    rows=[]
    with open(path) as src:
        for line in src:
            try:rows.append(json.loads(line))
            except ValueError:pass
    return rows

def summarize(rows):
    entries={};probes={};initial_probes={};shadow_images={};baseline_meta={};baseline_images={};creates=[]
    counts=collections.Counter(r.get('kind') for r in rows)
    start=next((r for r in rows if r.get('kind')=='start'),{})
    summary=next((r for r in rows if r.get('kind')=='summary'),{})
    shutdown=next((r for r in rows if r.get('kind')=='shutdown'),{})
    for r in rows:
        if r.get('kind')=='scan_page':
            lm=parse_http_date(r.get('last_modified',''))
            for i,mh in enumerate(r.get('mh') or []):
                info={'scan_t':r['t'],'published_t':lm,'ad':r.get('ad'),'page':r.get('page'),'index':i,'n':r.get('n')}
                if mh not in entries:entries[mh]=info
                elif lm and (not entries[mh].get('published_t') or lm<entries[mh]['published_t']):entries[mh]['published_t']=lm
        elif r.get('kind')=='probe_result' and r.get('mh'):
            probes[r['mh']]=r
            initial_probes.setdefault(r['mh'],r)
        elif r.get('kind')=='image_result' and r.get('meta_mh'):shadow_images[r['meta_mh']]=r
        elif r.get('kind')=='baseline_metadata_result' and r.get('mh'):baseline_meta.setdefault(r['mh'],r)
        elif r.get('kind')=='baseline_image_result' and r.get('meta_mh'):baseline_images[r['meta_mh']]=r
        elif r.get('kind')=='create':creates.append(r)

    def content_index(images):
        out={}
        for row in images.values():
            key=content_key(row.get('image'))
            if key:out.setdefault(key,row)
        return out
    shadow_by_content=content_index(shadow_images);baseline_by_content=content_index(baseline_images)
    def image_for(meta_row,by_meta,by_content,mh):
        if not meta_row:return None
        direct=by_meta.get(mh)
        if direct:return direct
        image=meta_row.get('image')
        return by_content.get(content_key(image)) if image else None

    correlated=[]
    first_seen={}
    for c in sorted(creates,key=lambda r:r['t']):
        mh=c.get('mh');first=mh not in first_seen
        if first:first_seen[mh]=c['t']
        row={'mint':c.get('mint'),'cid':c.get('cid'),'t':c.get('t'),'mh':mh,'signature':c.get('signature'),
             'repeat':bool(c.get('repeat')),'first':first}
        e=entries.get(mh)
        if e:
            row['entry_scan_delta_ms']=round((e['scan_t']-c['t'])*1000,2)
            row['entry_before_scan']=e['scan_t']<c['t']
            if row['entry_before_scan']:row['entry_scan_lead_ms']=round((c['t']-e['scan_t'])*1000,2)
            if e.get('published_t'):
                row['entry_before_publish']=e['published_t']<c['t']
                row['entry_publish_delta_ms']=round((e['published_t']-c['t'])*1000,2)
        p=probes.get(mh)
        if p and p.get('content_kind') in ('raw_token_ipfs','pb_token_ipfs'):
            write_done=p.get('metadata_write_done_t') or p.get('done_t',0)
            row['shadow_metadata_done_t']=write_done if p.get('metadata_write')=='written' else None
            row['shadow_metadata_ready_before']=bool(row['shadow_metadata_done_t'] and write_done<c['t'])
        sim=image_for(p,shadow_images,shadow_by_content,mh)
        if sim:
            row['shadow_image_complete']=bool(sim.get('complete'))
            row['shadow_image_done_t']=sim.get('done_t')
            bind_t=(p or {}).get('validated_t') or (p or {}).get('metadata_write_done_t') or (p or {}).get('done_t',0)
            ready_t=max(sim.get('done_t',0),bind_t)
            if sim.get('complete') and bind_t:
                row['shadow_image_delay_ms']=max(0,round((ready_t-c['t'])*1000,2))
                row['shadow_image_ready_before']=ready_t<c['t']
        bm=baseline_meta.get(mh)
        bim=image_for(bm,baseline_images,baseline_by_content,mh)
        if bm:
            write_done=bm.get('metadata_write_done_t') or bm.get('done_t',0)
            row['baseline_metadata_done_t']=write_done if bm.get('metadata_write')=='written' else None
        if bim:
            row['baseline_image_complete']=bool(bim.get('complete'))
            row['baseline_image_done_t']=bim.get('done_t')
            bind_t=(bm or {}).get('validated_t') or (bm or {}).get('metadata_write_done_t') or (bm or {}).get('done_t',0)
            ready_t=max(bim.get('done_t',0),bind_t)
            if bim.get('complete') and bind_t:
                row['baseline_image_delay_ms']=max(0,round((ready_t-c['t'])*1000,2))
                row['baseline_image_ready_before']=ready_t<c['t']
        delays=[]
        if isinstance(row.get('shadow_image_delay_ms'),(int,float)):delays.append(row['shadow_image_delay_ms'])
        if isinstance(row.get('baseline_image_delay_ms'),(int,float)):delays.append(row['baseline_image_delay_ms'])
        if delays:row['combined_image_delay_ms']=min(delays)
        correlated.append(row)

    def count(pred,rows=correlated):return sum(1 for r in rows if pred(r))
    def within(field,ms,rows=None):return count(lambda r:isinstance(r.get(field),(int,float)) and r[field]<=ms,correlated if rows is None else rows)
    firsts=[r for r in correlated if r.get('first')]
    repeats=[r for r in correlated if r.get('repeat')]
    complete_shadow=[r for r in shadow_images.values() if r.get('complete')]
    complete_baseline=[r for r in baseline_images.values() if r.get('complete')]
    probe_statuses=collections.Counter(str(r.get('status')) for r in probes.values() if r.get('status'))
    probe_errors=collections.Counter(r.get('error') for r in probes.values() if r.get('error'))
    probe_kinds=collections.Counter(r.get('content_kind') for r in probes.values() if r.get('verified'))
    baseline_statuses=collections.Counter(str(r.get('status')) for r in baseline_meta.values() if r.get('status'))
    fresh_scan_delays=[];backlog_scan_delays=[];steady_scan_delays=[];startup_scan_delays=[]
    warm_t=(start.get('t') or 0)+30
    for p in initial_probes.values():
        lm=parse_http_date(p.get('entry_last_modified',''))
        delay=p.get('scan_to_probe_ms')
        if lm and isinstance(delay,(int,float)):
            (fresh_scan_delays if p.get('entry_t',0)-lm<30 else backlog_scan_delays).append(delay)
        if isinstance(delay,(int,float)):
            (steady_scan_delays if p.get('entry_t',0)>=warm_t else startup_scan_delays).append(delay)
    gaps=[]
    first_t={}
    for r in sorted(correlated,key=lambda x:x['t']):
        if r['mh'] not in first_t:first_t[r['mh']]=r['t']
        elif r.get('repeat'):gaps.append(r['t']-first_t[r['mh']])
    return {
      'rows':len(rows),'events':len(creates),'events_unique_metadata':len(firsts),'repeat_events':len(repeats),
      'repeat_events_pct':round(len(repeats)/len(correlated)*100,2) if correlated else None,
      'repeat_gap_s_p50':median(gaps),
      'scan_ads':counts['scan_ad'],'scan_pages':counts['scan_page'],'scan_truncated':counts['scan_truncated'],
      'entry_hashes_unique':len(entries),'probes':len(probes),'probe_rate_config':start.get('probe_rate'),
      'probe_statuses':dict(probe_statuses),'probe_errors':dict(probe_errors),'verified_kinds':dict(probe_kinds),
      'probe_ms_p50':median([r.get('ms') for r in initial_probes.values() if r.get('ms') is not None]),
      'probe_ms_p90':pct([r.get('ms') for r in initial_probes.values() if r.get('ms') is not None],.9),
      'scan_to_probe_ms_p50':median([r.get('scan_to_probe_ms') for r in initial_probes.values() if r.get('scan_to_probe_ms') is not None]),
      'scan_to_probe_ms_p90':pct([r.get('scan_to_probe_ms') for r in initial_probes.values() if r.get('scan_to_probe_ms') is not None],.9),
      'scan_to_probe_ms_max':max([r.get('scan_to_probe_ms') for r in initial_probes.values() if r.get('scan_to_probe_ms') is not None] or [None]),
      'fresh_scan_to_probe_ms_p50':median(fresh_scan_delays),'fresh_scan_to_probe_ms_p90':pct(fresh_scan_delays,.9),
      'backlog_scan_to_probe_ms_p50':median(backlog_scan_delays),'backlog_scan_to_probe_ms_p90':pct(backlog_scan_delays,.9),
      'steady_scan_to_probe_ms_p50':median(steady_scan_delays),'steady_scan_to_probe_ms_p90':pct(steady_scan_delays,.9),
      'startup_scan_to_probe_ms_p50':median(startup_scan_delays),'startup_scan_to_probe_ms_p90':pct(startup_scan_delays,.9),
      'probe_rate_wait_ms_p50':median([r.get('rate_wait_ms') for r in initial_probes.values() if r.get('rate_wait_ms') is not None]),
      'probe_rate_wait_ms_p90':pct([r.get('rate_wait_ms') for r in initial_probes.values() if r.get('rate_wait_ms') is not None],.9),
      'probe_read_bytes':sum(r.get('read',0) for r in probes.values()),
      'token_metadata_validated':sum(1 for r in probes.values() if r.get('content_kind') in ('raw_token_ipfs','pb_token_ipfs')),
      'shadow_images_attempted':len(shadow_images),'shadow_images_complete':len(complete_shadow),
      'shadow_image_bytes':sum(r.get('bytes',0) for r in complete_shadow),
      'baseline_metadata':len(baseline_meta),'baseline_statuses':dict(baseline_statuses),
      'baseline_images_attempted':len(baseline_images),'baseline_images_complete':len(complete_baseline),
      'baseline_image_bytes':sum(r.get('bytes',0) for r in complete_baseline),
      'events_with_entry_before_scan':count(lambda r:r.get('entry_before_scan')),
      'unique_metadata_entry_before_scan':len({r.get('mh') for r in correlated if r.get('entry_before_scan')}),
      'first_events_shadow_image_before':count(lambda r:r.get('shadow_image_ready_before'),firsts),
      'all_events_shadow_image_before':count(lambda r:r.get('shadow_image_ready_before')),
      'unique_first_shadow_image_before':len({r.get('mh') for r in firsts if r.get('shadow_image_ready_before')}),
      'shadow_within_1s':within('shadow_image_delay_ms',1000),'shadow_within_3s':within('shadow_image_delay_ms',3000),'shadow_within_5s':within('shadow_image_delay_ms',5000),
      'baseline_within_1s':within('baseline_image_delay_ms',1000),'baseline_within_3s':within('baseline_image_delay_ms',3000),'baseline_within_5s':within('baseline_image_delay_ms',5000),
      'combined_within_1s':within('combined_image_delay_ms',1000),'combined_within_3s':within('combined_image_delay_ms',3000),'combined_within_5s':within('combined_image_delay_ms',5000),
      'first_events_baseline_ready_at_event':count(lambda r:r.get('baseline_image_delay_ms')==0,firsts),
      'all_events_baseline_ready_at_event':count(lambda r:r.get('baseline_image_delay_ms')==0),
      'first_events_combined_ready_at_event':count(lambda r:r.get('combined_image_delay_ms')==0,firsts),
      'all_events_combined_ready_at_event':count(lambda r:r.get('combined_image_delay_ms')==0),
      'repeat_baseline_cache_before':count(lambda r:r.get('baseline_image_ready_before'),repeats),
      'repeat_combined_within_3s':within('combined_image_delay_ms',3000,repeats),
      'copycat_cache_hit_before':count(lambda r:r.get('baseline_image_ready_before') and not r.get('shadow_image_ready_before'),repeats),
      'copycat_rescue_3s':count(lambda r:(not (isinstance(r.get('shadow_image_delay_ms'),(int,float)) and r['shadow_image_delay_ms']<=3000)) and isinstance(r.get('combined_image_delay_ms'),(int,float)) and r['combined_image_delay_ms']<=3000,repeats),
      'probes_per_first_shadow_image':round(len(probes)/count(lambda r:r.get('shadow_image_ready_before'),firsts),2) if count(lambda r:r.get('shadow_image_ready_before'),firsts) else None,
      'max_probe_queue':summary.get('max_probe_queue'),'max_image_queue':summary.get('max_image_queue'),
      'shutdown':shutdown,'summary':summary,'correlated':correlated,
    }

def main(path,out=None):
    result=summarize(load(path))
    text=json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(',',':'))
    if out:open(out,'w').write(text+'\n')
    else:print(text)
if __name__=='__main__':main(sys.argv[1],sys.argv[2] if len(sys.argv)>2 else None)

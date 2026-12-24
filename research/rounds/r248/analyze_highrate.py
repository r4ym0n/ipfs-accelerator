"""R248 high-rate shadow summary, extending the R247 full-candidate analysis."""
import collections,json,os,statistics,sys

ROOT=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..'))
sys.path.insert(0,os.path.join(ROOT,'research/rounds/r247'))
sys.path.insert(0,os.path.join(ROOT,'research/rounds/r246'))
import analyze_full

def median(xs):return round(statistics.median(xs),2) if xs else None
def pct(xs,q):
    if not xs:return None
    xs=sorted(xs);return round(xs[min(len(xs)-1,int((len(xs)-1)*q))],2)

def summarize(path):
    rows=analyze_full.load(path)
    out=analyze_full.summarize(rows)
    start=next((r for r in rows if r.get('kind')=='start'),{})
    scan_end=next((r for r in rows if r.get('kind')=='scan_end'),{})
    probes=[r for r in rows if r.get('kind')=='probe_result']
    baselines=[r for r in rows if r.get('kind')=='baseline_metadata_result']
    firsts=[r for r in out['correlated'] if r.get('first')]
    scan_firsts=[r for r in firsts if r.get('entry_before_scan')]
    hit_firsts=[r for r in scan_firsts if r.get('shadow_image_ready_before')]
    warm_firsts=[r for r in firsts if start.get('t') and r.get('t',0)>=start['t']+120]
    warm_scan_firsts=[r for r in scan_firsts if start.get('t') and r.get('t',0)>=start['t']+120]
    warm_hit_firsts=[r for r in warm_scan_firsts if r.get('shadow_image_ready_before')]
    initial_probe_rows=[r for r in probes if not r.get('retry_round')]
    warm_probe_delays=[r.get('scan_to_probe_ms') for r in initial_probe_rows if start.get('t') and r.get('entry_t',0)>=start['t']+120 and isinstance(r.get('scan_to_probe_ms'),(int,float))]
    service=[r['ms']/1000 for r in initial_probe_rows if isinstance(r.get('ms'),(int,float))]
    scan_seconds=(scan_end.get('t')-start.get('t')) if start and scan_end else None
    probe_span=(max(r['t'] for r in probes)-min(r['t'] for r in probes)) if len(probes)>1 else None
    final_by_mh={r.get('mh'):r for r in probes}
    first_by_mh={}
    for row in probes:first_by_mh.setdefault(row.get('mh'),row)
    initial_404={r.get('mh') for r in initial_probe_rows if r.get('status')==404}
    bitswap_fallback_verified=sum(1 for mh in initial_404 if first_by_mh.get(mh,{}).get('transport')=='bitswap_fallback' and first_by_mh.get(mh,{}).get('verified'))
    bitswap_fallback_token=sum(1 for mh in initial_404 if first_by_mh.get(mh,{}).get('transport')=='bitswap_fallback' and first_by_mh.get(mh,{}).get('content_kind') in ('raw_token_ipfs','pb_token_ipfs'))
    retry_converted=sum(1 for mh in initial_404 if not first_by_mh.get(mh,{}).get('verified') and final_by_mh.get(mh,{}).get('verified'))
    retry_available=sum(1 for mh in initial_404 if not first_by_mh.get(mh,{}).get('verified') and final_by_mh.get(mh,{}).get('status') in (200,206))
    http_requests=sum(r.get('attempts',1) for r in probes)
    scan_end_t=scan_end.get('t')
    scan_initial=[r for r in initial_probe_rows if scan_end_t and r.get('t',0)<=scan_end_t]
    if any('attempt_ts' in r for r in probes):
        scan_http_requests=sum(1 for r in probes for ts in r.get('attempt_ts',[]) if scan_end_t and ts<=scan_end_t)
    else:
        scan_http_requests=sum(r.get('attempts',1) for r in scan_initial)
    entry_first_scan={}
    for row in rows:
        if row.get('kind')=='scan_page':
            for mh in row.get('mh') or []:entry_first_scan.setdefault(mh,row['t'])
    warm_entry_rates={}
    for warm in (30,60):
        if scan_end_t and scan_end_t>start.get('t',0)+warm:
            warm_entry_rates[str(warm)]=round(sum(1 for t in entry_first_scan.values() if t>=start.get('t',0)+warm)/(scan_end_t-start.get('t',0)-warm),2)
    out.update({
      'baseline_transport':start.get('baseline_transport'),
      'baseline_worker_count':start.get('baseline_workers'),
      'baseline_peer_connect':next((r for r in rows if r.get('kind')=='peer_connect' and r.get('node')=='event'),None),
      'shadow_peer_connect':next((r for r in rows if r.get('kind')=='peer_connect' and r.get('node')=='shadow'),None),
      'scan_seconds':round(scan_seconds,2) if scan_seconds else None,
      'entries_per_scan_second':round(out.get('entry_hashes_unique',0)/scan_seconds,2) if scan_seconds else None,
      'entries_per_scan_second_after_warmup':warm_entry_rates,
      'scan_window_probe_rate':round(len(scan_initial)/scan_seconds,2) if scan_seconds else None,
      'scan_window_http_rate':round(scan_http_requests/scan_seconds,2) if scan_seconds else None,
      'probe_achieved_rate':round(len(probes)/probe_span,2) if probe_span else None,
      'probe_http_achieved_rate':round(http_requests/probe_span,2) if probe_span else None,
      'probe_mean_ms':round(statistics.mean(r['ms'] for r in initial_probe_rows if r.get('ms') is not None),2) if initial_probe_rows else None,
      'probe_attempts':dict(collections.Counter(str(r.get('attempts',1)) for r in probes)),
      'probe_retry_rounds':dict(collections.Counter(str(r.get('retry_round',0)) for r in probes)),
      'initial_404':len(initial_404),
      'initial_404_bitswap_fallback_verified':bitswap_fallback_verified,
      'initial_404_bitswap_fallback_token':bitswap_fallback_token,
      'bitswap_fallback_ms_p50':median([r.get('bitswap_fallback_ms') for r in initial_probe_rows if r.get('bitswap_fallback_ms') is not None]),
      'initial_404_retry_converted':retry_converted,
      'initial_404_retry_available':retry_available,
      'probe_http_requests':http_requests,
      'requests_per_first_shadow_image':round(http_requests/len(hit_firsts),2) if hit_firsts else None,
      'probe_worker_estimated_capacity':round(start.get('probe_workers',0)/statistics.mean(service),2) if service else None,
      'baseline_errors':dict(collections.Counter(r.get('error') for r in baselines if r.get('error'))),
      'baseline_attempts':dict(collections.Counter(str(r.get('attempts')) for r in baselines)),
      'baseline_verified':sum(bool(r.get('verified')) for r in baselines),
      'baseline_ms_p50':median([r.get('ms') for r in baselines if r.get('ms') is not None]),
      'baseline_ms_p90':pct([r.get('ms') for r in baselines if r.get('ms') is not None],.9),
      'first_entry_publish_before':sum(bool(r.get('entry_before_publish')) for r in firsts),
      'first_entry_scanned':sum(r.get('entry_scan_delta_ms') is not None for r in firsts),
      'first_publish_before_scan_after':sum(bool(r.get('entry_before_publish')) and not bool(r.get('entry_before_scan')) for r in firsts),
      'first_scan_before':len(scan_firsts),
      'scan_before_lead_ms_p50':median([r.get('entry_scan_lead_ms') for r in scan_firsts if r.get('entry_scan_lead_ms') is not None]),
      'scan_before_lead_ms_p90':pct([r.get('entry_scan_lead_ms') for r in scan_firsts if r.get('entry_scan_lead_ms') is not None],.9),
      'scan_before_hit_lead_ms_p50':median([r.get('entry_scan_lead_ms') for r in hit_firsts if r.get('entry_scan_lead_ms') is not None]),
      'first_scan_before_shadow_hit':len(hit_firsts),
      'scan_before_conversion_pct':round(len(hit_firsts)/len(scan_firsts)*100,2) if scan_firsts else None,
      'warm120_scan_to_probe_ms_p50':median(warm_probe_delays),
      'warm120_scan_to_probe_ms_p90':pct(warm_probe_delays,.9),
      'warm120_firsts':len(warm_firsts),
      'warm120_scan_coverage_pct':round(len(warm_scan_firsts)/len(warm_firsts)*100,2) if warm_firsts else None,
      'warm120_scan_before':len(warm_scan_firsts),
      'warm120_scan_before_shadow_hit':len(warm_hit_firsts),
      'warm120_scan_before_conversion_pct':round(len(warm_hit_firsts)/len(warm_scan_firsts)*100,2) if warm_scan_firsts else None,
    })
    misses=[]
    probe_by_mh={r.get('mh'):r for r in probes}
    for row in scan_firsts:
        if row.get('shadow_image_ready_before'):continue
        probe=probe_by_mh.get(row['mh'])
        item={'mint':row.get('mint'),'mh':row.get('mh'),'entry_scan_lead_ms':row.get('entry_scan_lead_ms')}
        if not probe:item['reason']='not_probed'
        else:
            item.update({'status':probe.get('status'),'content_kind':probe.get('content_kind'),
                         'scan_to_probe_ms':probe.get('scan_to_probe_ms'),'validated_delta_s':round((probe.get('validated_t') or probe.get('done_t',0))-row['t'],2) if probe.get('verified') else None})
            if row.get('shadow_image_done_t'):item['image_delta_s']=round(row['shadow_image_done_t']-row['t'],2)
            item['reason']='late_or_incomplete'
        misses.append(item)
    out['scan_before_misses']=misses
    return out

def main(path,outpath=None):
    result=summarize(path)
    text=json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(',',':'))
    if outpath:open(outpath,'w').write(text+'\n')
    else:print(text)

if __name__=='__main__':main(sys.argv[1],sys.argv[2] if len(sys.argv)>2 else None)

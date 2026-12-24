"""Compute directly from timed receipts. Include all eligible events, even missing results."""
import json,sys,statistics,math,time
from collections import Counter
from pathlib import Path
from datetime import datetime,timezone

def load(name):
    p=Path(name+'.jsonl')
    return [json.loads(line) for line in p.read_text().splitlines() if line.endswith('}')] if p.exists() else []

def quantile(values):
    if not values:return '—'
    v=sorted(values)
    return f'{statistics.median(v):g} / {v[math.ceil(len(v)*.95)-1]}'

def describe(prefix,wait=10):
    now=time.time()
    def get(name):return load(prefix+'-'+name)
    all_events=get('events')
    ev={r['tx']:r for r in all_events if now-r['t0']>=wait}
    valid={k:r for k,r in ev.items() if r['meta']}
    out={x['tx']:x for x in get('results') if x['tx'] in valid}
    ready={(x['tx'],x['kind']):x for x in get('ready') if x['tx'] in valid}
    meta={k:r['ms'] for (k,t),r in ready.items() if t=='metadata'}
    logo={k:r['ms'] for (k,t),r in ready.items() if t=='logo'}
    pair={k:max(meta[k],logo[k]) for k in meta.keys()&logo.keys()}
    primary={r['tx']:r['ms'] for r in load('gateway-results') if r['mode']=='hybrid' and r.get('verified') and r['tx'] in valid}
    stamp=datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
    lines=['# Metadata 与 logo 独立推送实验','',f'{stamp} 更新。记录 {len(all_events)} 笔，已满 {wait} 秒的交易 {len(ev)} 笔。其中 {len(valid)} 笔有可处理的元数据根，其余 {len(ev)-len(valid)} 笔无根或路径不支持。下表分母 {len(valid)}，未返回也计入。','',
        '|完成阶段|≤500 ms|≤1 s|≤3 s|≤10 s|10 秒未完成|成功 P50 / P95 ms|','|---|---:|---:|---:|---:|---:|---:|']
    for title,grp in [('metadata',meta),('logo',logo),('两份均已确认',pair),('原服务仅推 logo',primary)]:
        values=[v for v in grp.values() if v<=10000]
        rates=[str(sum(v<=t for v in values)) for t in (500,1000,3000,10000)]
        lines.append('|'+ '|'.join([title,*rates,str(len(valid)-len(values)),quantile(values)])+'|')
    ok={k for k,v in pair.items() if v<=10000}
    gaps=[logo[k]-meta[k] for k in ok]
    lines+=['',f'两份都在 10 秒内可读的 {len(ok)} 笔中，{sum(x>0 for x in gaps)} 笔先确认 metadata，图片减元数据的配对间隔 P50 / P95 为 {quantile(gaps)} ms。']
    if ok:
        comp=[r for k,r in out.items() if k in ok]
        lines+=[f'其中 {sum(r["meta_source"]!=r["image_source"].split("-")[0] for r in comp)} 笔由不同抓取路径完成元数据和图片，路径标识不能证明供应商独立。多块图片 {sum(r["blocks"]>1 for r in comp)} 笔。']
    audits=[r for r in get('audit') if r['tx'] in valid]
    if audits:lines+=[f'独立 HTTP 复读与引用核对通过 {sum(r["status"]=="ok" for r in audits)}/{len(audits)} 笔。']
    by={(r['tx'],r['width']):r for r in get('batch') if r['tx'] in valid}
    paired=[(by[k,1],by[k,8]) for k in valid if (k,1) in by and (k,8) in by]
    one=[(x,y) for x,y in paired if x['status']==y['status']=='ok' and x['blocks']>1 and y['blocks']>1]
    assert all(x['digest']==y['digest'] and x['cid']==y['cid'] for x,y in one)
    lines+=['','## 取块对照','',f'配对探针有 {len(paired)} 笔双侧记录，{len(one)} 笔双侧成功且为多块，其中 {len({x["cid"] for x,y in one})} 个唯一图片根。成功组中批量更快 {sum(x["ms"]>y["ms"] for x,y in one)} 笔。逐块 P50 / P95 为 {quantile([x["ms"] for x,y in one])} ms，批量为 {quantile([y["ms"] for x,y in one])} ms。逐笔耗时减少量 P50 / P95 为 {quantile([x["ms"]-y["ms"] for x,y in one])} ms。','',
      '两条连接各读一次同一根，按 CID 分配连接角色，宽度分别为 1、8。计时至文件重建与 CID 验证，独立推送采用最先完整返回的文件。并行实验存在共享缓存和资源竞争。','',
      f'事件结果分布 {dict(Counter(r["status"] for r in out.values()))}，尚无最终记录 {len(valid)-len(out)} 笔。探针逐次结果 {dict(Counter(x["status"] for x in by.values()))}。']
    for w in (1,8):
        attempts=[x for x in by.values() if x['width']==w]
        lines.append(f"\n宽度 {w} 的探针重建成功 {sum(x['status']=='ok' for x in attempts)}/{len(attempts)}，包含单块 UnixFS。")
    paired=[k for k in valid if k in primary and k in logo and max(primary[k],logo[k])<=10000]
    lines+=['',f"两组 10 秒内均收到图片的 {len(paired)} 笔中，分开推送的图片更早 {sum(logo[k]<primary[k] for k in paired)} 笔。原服务图片减分开推送图片的配对差 P50 / P95 为 {quantile([primary[k]-logo[k] for k in paired])} ms。"]
    lines+=['',f"无可处理根的平台分布 {dict(Counter(x['launchpad'] for x in ev.values() if not x['meta']))}。"]
    return '\n'.join(lines)+'\n'

def refresh(prefix):
    temp=Path('.lab-kubo/'+prefix+'-report.tmp')
    temp.write_text(describe(prefix))
    temp.replace(prefix.upper()+'_REPORT.md')

if __name__=='__main__':
    print(describe(sys.argv[1] if len(sys.argv)>1 else 'split'))

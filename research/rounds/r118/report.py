"""Offline, no external resources. Scores are calculated from complete WS windows."""
import csv,html,sys,json,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import run,window
paths=list(map(Path,sys.argv[1:]))
dest=Path('docs/results')
data=run(paths)
dest.joinpath('r118.json').write_text(json.dumps(data,indent=2))
parts=['''<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>VM全量验收 · R118</title>
<style>body{max-width:1050px;margin:auto;background:#f5f7fa;color:#172b41;font:16px/1.6 system-ui;padding:20px}small{color:#4c6375}section{overflow:auto}table{border-collapse:collapse;background:white;width:100%;white-space:nowrap}th,td{text-align:right;padding:9px;border-bottom:1px solid #dde4ee;font-variant-numeric:tabular-nums}th:first-child,td:first-child{text-align:left}th{background:#142f48;color:white}.yes{color:#00664f}.no{color:#a23822}b{font-size:1.4em}h2{margin-top:2em}</style>
<small>VM · R118 · 2026-12-21</small><h1>metadata 与完整图片加载</h1>''']
r=data['all']['race']
def fmt(x):return '未完成' if x is None else f'{x:.1f}'
parts.append(f"<b>全量 P50 {fmt(r['p50'])} ms</b>　完成 {r['ok']} / {r['n']}　低于 200 ms 共 {r['lt200']} 次")
pairs=[]
for d in paths:
    hints={(x['token'],x['meta']):x for x in map(json.loads,(d/'events.jsonl').open()) if x['kind']=='hint'}
    for row in window(d):
        e=row['event']
        h=hints.get((e['token'],e['meta']))
        if h and 'done' in h:pairs.append((h['done']-h['at'])*1000)
if pairs:
    import statistics
    parts.append(f'<p style="padding:14px;background:#fff0ce">从 PumpDev 提示到读完原图的中位耗时为 {statistics.median(pairs):.2f} ms。匹配且完成预取的 {len(pairs)} 个事件中，{sum(t<200 for t in pairs)} 个在提示后 200 ms 内就绪。上方数字只计算链上消息到达后的等待时间。本次提示提前量较大，不能据此推断低延迟链上订阅的表现。</p>')
parts.append('<p>从收到链上事件到读完原图。失败和未处理耗时按无穷计。分位值落在未完成部分时标记为未完成。窗口内按 mint 去重。</p><section><table><tr><th>范围</th><th>组别</th><th>完成</th><th>低于 200 ms</th><th>全量 P50</th><th>全量 P95</th><th>全量 P99</th><th>成功 P95</th><th>成功 P99</th></tr>')
for key,title in [('all','全部'),('ipfs','IPFS 根'),('other','其他来源'),('first_image','首次已知图片')]+[(p.name,p.name) for p in paths]:
    for arm,name in [('base','对照'),('race','加速')]:
        s=data[key][arm]
        style='yes' if s['passed'] else 'no'
        parts.append(f"<tr><td>{html.escape(title)}</td><td>{name}</td><td>{s['ok']}/{s['n']}</td><td>{s['lt200']}</td><td class={style}>{fmt(s['p50'])}</td>"+''.join('<td>'+fmt(s[k])+'</td>' for k in ('p95','p99','success95','success99'))+'</tr>')
parts.append('</table></section><small>单位为毫秒。首次图片按已知 CID 或 HTTPS 地址摘要去重。两组共用网络出口，两组从空仓启动，只有加速组通过 PumpDev 提前请求 IPFS 内容。</small><h2>各时间点完成占比</h2>')
for limit in (200,500,1000,3000,10000):
    for a,name,color in [('base','对照','#647e94'),('race','加速','#078076')]:
        s=data['all'][a]
        n=s['lt200'] if limit==200 else s['by_ms'][limit]
        parts.append(f'<div style="display:grid;grid-template-columns:145px auto 65px;align-items:center;gap:10px"><span>{name} {limit} ms</span><div style="background:{color};height:12px;width:{100*n/s["n"]}%"></div>{n}/{s["n"]}</div>')
from phase_table import build
parts.append(build(paths,window,fmt))
parts.append('<p>200 ms 使用严格小于，其余时间点含等号。</p></html>')
dest.joinpath('r118.html').write_text(''.join(parts))
with dest.joinpath('r118.csv').open('w',encoding='utf-8-sig') as f:
    w=csv.writer(f)
    w.writerow(['窗口','mint','来源','对照 ms','加速 ms','加速 metadata 完成 ms','加速状态','失败阶段','错误','字节数'])
    for p in paths:
        for row in window(p):
            e=row['event'];a=row.get('race',{});b=row.get('base',{})
            w.writerow([p.name,e['token'],e['uri_kind'],b.get('logo_end') if b.get('ok') else '',a.get('logo_end') if a.get('ok') else '',a.get('metadata_end'),a.get('metadata_flight'),'' if a.get('ok') else a.get('step','未支持'),a.get('error'),a.get('logo_bytes')])

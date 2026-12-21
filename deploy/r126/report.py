"""Read R124–126 actual observation times; user request outcome stays independent."""
import csv,json,html
from pathlib import Path
d=Path('docs/results')
with (d/'r125.csv').open() as f:rows=list(csv.DictReader(f))
o={r['key']:r['Last-Modified'] for r in map(json.loads,Path('runs/r126/objects.jsonl').read_text().splitlines()) if r['status']==200}
h=['''<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>香港 IPNI 广告时序</title><style>
body{margin:24px auto;padding:0 14px;max-width:960px;background:#f5f7fa;color:#132d44;font:16px/1.6 system-ui}section{overflow:auto;background:white}table{width:100%;border-collapse:collapse;white-space:nowrap}th,td{padding:7px 12px;text-align:right;border-bottom:1px solid #dee4ee}th{background:#123456;color:white}td:first-child{text-align:left}small{color:#536578}b{color:#037662}.bar{position:relative;width:240px;height:16px;background:linear-gradient(90deg,#edf3f8 49.7%,#123456 49.7%,#123456 50.3%,#edf3f8 50.3%)}</style>
<small>香港 · 2026-12-21 · R124–R126</small><h1>Pinata 广告能提前找到图片吗？</h1>
<p>独立用户事件窗口 125 秒，广告观察 205 秒。按首次见到的根去重。以 PumpDev 通知为零点，负值表示更早，正值表示更晚。下表中的广告时间取发布端对象 Last-Modified，仅有秒级精度。收到时间取本地完成条目校验的时刻。</p>''']
for role,title in [('image','原图'),('meta','Metadata')]:
    unique={}
    for x in rows:
        if x['role']==role:unique.setdefault(x['cid'],x)
    hits=sorted((x for x in unique.values() if x.get('vs_pump')),key=lambda x:-float(x['vs_pump']))
    h.append(f'<h2>{title} · {len(unique)} 个不同根</h2><p>匹配 {len(hits)} 个，其中 <b>{sum(float(x["vs_pump"])>0 for x in hits)} 个提前</b>。未观察到的根不进入下表。条形图左右各 15 秒，超出范围看数值。</p><section><table><tr><th>mint 前缀</th><th>广告时间差 (秒)</th><th>收到时间差 (秒)</th><th>提前 ← 0 → 晚到</th><th>原请求低于 200 ms</th></tr>')
    for x in hits:
        v=-float(x['vs_pump'])/1000
        pub=o[x['ad']]-float(x['pump'])
        w=min(120,8*abs(v))
        left=120-w if v<0 else 120
        color='#138071' if v<0 else '#c35a2b'
        h.append(f"""<tr><td>{html.escape(x['mint'][:10])}</td><td>{pub:+.1f}</td><td>{v:+.2f}</td><td><div class="bar"><div style="position:absolute;left:{left}px;width:{w}px;background:{color};height:16px"></div></div></td><td>{'是' if x['fast']=='True' else '否'}</td></tr>""")
    h.append('</table></section>')
h.append('<p>广告未用于此次预热。mint 在事后关联，不能从哈希直接识别。逐根 CSV 的 vs_pump 表示领先毫秒数，正负方向与本表的到达时间差相反。</p></html>')
(d/'r126.html').write_text(''.join(h))
